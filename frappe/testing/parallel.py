import argparse
import fcntl
import importlib
import json
import logging
import os
import re
import secrets
import shutil
import signal
import socket
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import unittest
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path

import click

import frappe
from frappe.testing.config import TestConfig, TestParameters
from frappe.testing.discovery import TestRunnerError, iter_app_test_modules

XML_DECLARATION_RE = re.compile(rb"<\?xml[^?]*\?>")
GENERATED_DB_NAME_RE = re.compile(r"^_[0-9a-f]{16}$")
SANDBOX_MODE_RE = re.compile(rb"^/\*M?!999999\\- enable the sandbox mode \*/\r?\n?$")
DEFINER_RE = re.compile(rb"DEFINER=`[^`]+`@`[^`]+`\s*")


@dataclass(frozen=True)
class ModuleTarget:
	app: str
	module: str
	size: int = 0
	weight: float | None = None
	# "2/3" runs the second third of the module's tests. Empty runs all of them.
	part: str = ""

	@property
	def timings_key(self) -> str:
		return f"{self.module} {self.part}".rstrip()


@dataclass(frozen=True)
class WorkerSite:
	name: str
	sites_path: Path
	db_type: str = "mariadb"
	db_name: str | None = None
	db_user: str | None = None
	is_ephemeral: bool = False
	redis_process: subprocess.Popen | None = None


@dataclass
class WorkerSpec:
	worker_id: int
	site: str
	sites_path: str
	queue_dir: str
	app: str | None = None
	verbose: bool = False
	tests: list[str] = field(default_factory=list)
	failfast: bool = False
	skip_before_tests: bool = False
	selected_categories: list[str] = field(default_factory=list)
	lightmode: bool = False
	test_service: str | None = None
	coverage: bool = False
	coverage_file: str | None = None
	junit_xml_output: str | None = None
	summary_file: str | None = None
	retries: int = 0
	stop_after_failure: bool = False


def default_worker_count(site: str) -> int:
	"""Worker processes when the caller names no number: every CPU on GitHub Actions, else one.
	Copying the site for them must need no password prompt."""
	if workers := os.environ.get("FRAPPE_TEST_WORKERS"):
		return max(1, int(workers))
	if os.environ.get("GITHUB_ACTIONS") != "true":
		return 1
	conf = frappe.get_site_config(sites_path=".", site_path=site)
	can_copy_site = conf.get("test_database_clone_command") or conf.get("root_password")
	return available_cpus() if can_copy_site else 1


def available_cpus() -> int:
	"""CPUs this process can use, which a container's quota can put below what the machine has."""
	cpus = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count() or 1
	try:
		quota, period = Path("/sys/fs/cgroup/cpu.max").read_text().split()
		return max(1, min(cpus, round(int(quota) / int(period))))
	except (OSError, ValueError):
		return cpus


class WorkQueue:
	def __init__(self, queue_dir: Path) -> None:
		self.modules_path = queue_dir / "modules.json"
		self.cursor_path = queue_dir / "cursor"
		self.lock_path = queue_dir / "queue.lock"
		self.stop_path = queue_dir / "stop"

	def initialize(self, targets: list[ModuleTarget]) -> None:
		self.modules_path.write_text(
			json.dumps([{"app": t.app, "module": t.module, "part": t.part} for t in targets]),
			encoding="utf-8",
		)
		self.cursor_path.write_text("0\n", encoding="utf-8")
		self.lock_path.touch(exist_ok=True)

	def load_targets(self) -> list[dict[str, str]]:
		return json.loads(self.modules_path.read_text(encoding="utf-8"))

	def signal_stop(self) -> None:
		self.stop_path.touch(exist_ok=True)

	def take_next(self, targets: list[dict[str, str]]) -> dict[str, str] | None:
		if self.stop_path.exists():
			return None
		with self.lock_path.open("a+") as lock_file:
			fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
			try:
				if self.stop_path.exists():
					return None
				index = int(self.cursor_path.read_text(encoding="utf-8").strip() or "0")
				if index >= len(targets):
					return None
				self.cursor_path.write_text(f"{index + 1}\n", encoding="utf-8")
				return targets[index]
			finally:
				fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def discover_app_test_modules(apps: list[str]) -> list[ModuleTarget]:
	targets = [
		ModuleTarget(app=app, module=module_name, size=file_path.stat().st_size)
		for app, module_name, file_path in iter_app_test_modules(apps)
	]
	targets.sort(key=lambda item: (-item.size, item.module))
	return targets


def _target_weight(target: ModuleTarget) -> float:
	if target.weight is not None and target.weight > 0:
		return target.weight
	return float(max(target.size, 1))


def load_module_timings(path: str | Path) -> dict[str, float]:
	timings_file = Path(path)
	if not timings_file.is_file():
		return {}
	raw = timings_file.read_text(encoding="utf-8").strip()
	if not raw:
		return {}
	data = json.loads(raw)
	if not isinstance(data, dict):
		return {}
	return {
		str(module): float(seconds)
		for module, seconds in data.items()
		if isinstance(seconds, int | float) and not isinstance(seconds, bool) and seconds > 0
	}


def _load_site_timings(site_path: Path) -> dict[str, float]:
	"""The timings file that whoever prepared the site left for it."""
	path = frappe.get_site_config(sites_path=str(site_path.parent), site_path=str(site_path)).get(
		"test_module_timings"
	)
	return load_module_timings(path) if path else {}


def apply_module_timings(targets: list[ModuleTarget], timings: dict[str, float]) -> list[ModuleTarget]:
	if not timings:
		return list(targets)
	targets = split_modules(targets, timings)
	known = [timings[t.timings_key] for t in targets if t.timings_key in timings]
	fallback = statistics.median(known or list(timings.values()))
	weighted = [replace(t, weight=timings.get(t.timings_key, fallback)) for t in targets]
	weighted.sort(key=lambda item: (-_target_weight(item), item.module))
	return weighted


def split_modules(targets: list[ModuleTarget], timings: dict[str, float]) -> list[ModuleTarget]:
	"""Replace each module that the timings list in parts ("module 1/3", "module 2/3" …) by its parts.
	Only a module whose tests do not depend on each other may be listed so."""
	counts = {}
	for key in timings:
		module, _, part = key.partition(" ")
		if part:
			counts[module] = int(part.partition("/")[2])
	return [
		replace(target, part=part) for target in targets for part in _get_parts(counts.get(target.module, 1))
	]


def _get_parts(count: int) -> list[str]:
	return [f"{index}/{count}" for index in range(1, count + 1)] if count > 1 else [""]


def take_part(suite: unittest.TestSuite, part: str) -> unittest.TestSuite:
	"""The tests of the suite that belong to one part, in their order."""
	from frappe.testing.runner import TestRunner

	if not part:
		return suite
	index, count = map(int, part.split("/"))
	tests = list(TestRunner._iterate_suite(suite))
	return unittest.TestSuite(tests[len(tests) * (index - 1) // count : len(tests) * index // count])


def write_module_timings(summary_parts: list[Path], output_path: Path) -> None:
	merged: dict[str, float] = {}
	for path in summary_parts:
		if not path.is_file():
			continue
		data = json.loads(path.read_text(encoding="utf-8"))
		for module, seconds in (data.get("module_timings") or {}).items():
			if isinstance(seconds, int | float) and seconds >= 0:
				merged[str(module)] = round(float(seconds), 3)
	output_path.parent.mkdir(parents=True, exist_ok=True)
	output_path.write_text(json.dumps(dict(sorted(merged.items())), indent=2) + "\n", encoding="utf-8")


def select_shard(targets: list[ModuleTarget], shard_index: int, shard_total: int) -> list[ModuleTarget]:
	if shard_total <= 1:
		return list(targets)
	buckets: list[list[ModuleTarget]] = [[] for _ in range(shard_total)]
	weights = [0.0] * shard_total
	for target in targets:
		idx = min(range(shard_total), key=lambda i: (weights[i], i))
		buckets[idx].append(target)
		weights[idx] += _target_weight(target)
	return buckets[shard_index - 1]


def load_module_list(path: str, app: str | None = None) -> list[ModuleTarget]:
	targets: list[ModuleTarget] = []
	seen: set[str] = set()
	for raw_line in Path(path).read_text(encoding="utf-8").splitlines():
		entry = raw_line.strip()
		if not entry or entry.startswith("#"):
			continue
		if entry.endswith(".py") or "/" in entry:
			normalized = entry.removeprefix("./").removesuffix(".py").replace("/", ".")
		else:
			normalized = entry
		if normalized in seen:
			continue
		seen.add(normalized)
		target_app = app or normalized.split(".")[0]
		size = 0
		try:
			app_root = Path(frappe.get_app_path(target_app)).parent
			file_path = app_root.joinpath(*normalized.split(".")).with_suffix(".py")
			if file_path.is_file():
				size = file_path.stat().st_size
		except Exception:
			pass
		targets.append(ModuleTarget(app=target_app, module=normalized, size=size))
	targets.sort(key=lambda item: (-item.size, item.module))
	return targets


def retry_failed_tests(result, retries: int, *, failfast: bool = False):
	from frappe.parallel_test_runner import report_flaky
	from frappe.testing.result import TestResult

	for _ in range(retries):
		failed = [test for test, _ in result.failures + result.errors]
		if not failed or not all(hasattr(test, "_testMethodName") for test in failed):
			return result
		names = [test.id() for test in failed]
		first_error = {
			test.id(): (trace.strip().splitlines() or [""])[-1]
			for test, trace in result.failures + result.errors
		}
		click.secho(f"\nRunning {len(names)} failed test(s) again", fg="yellow")
		if getattr(frappe.local, "db", None) is not None:
			frappe.db.rollback()
		retry_result = TestResult(stream=sys.stderr, descriptions=True, verbosity=2, failfast=failfast)
		retry_result.startTestRun()
		unittest.TestLoader().loadTestsFromNames(names)(retry_result)
		retry_result.stopTestRun()
		still = {test.id() for test, _ in retry_result.failures + retry_result.errors}
		if flaky := [name for name in names if name not in still]:
			click.secho(f"Flaky, passed when run again: {', '.join(flaky)}", fg="yellow")
			report_flaky({name: first_error[name] for name in flaky})
		result = retry_result
	return result


def discover_doctype_test_modules(doctypes: list[str], app: str | None = None) -> list[ModuleTarget]:
	targets: list[ModuleTarget] = []
	seen: set[str] = set()
	for doctype in doctypes:
		module = frappe.db.get_value("DocType", doctype, "module")
		if not module:
			raise TestRunnerError(f"Invalid doctype {doctype}")
		doctype_app = frappe.db.get_value("Module Def", module, "app_name")
		if app is not None and doctype_app != app:
			raise TestRunnerError(f"Mismatch between specified app '{app}' and doctype app '{doctype_app}'")
		target_app = app or doctype_app
		test_module = frappe.modules.utils.get_module_name(doctype, module, "test_")
		if test_module in seen:
			continue
		seen.add(test_module)
		file_path = (
			Path(frappe.get_app_path(target_app)).parent.joinpath(*test_module.split(".")).with_suffix(".py")
		)
		targets.append(
			ModuleTarget(
				app=target_app,
				module=test_module,
				size=file_path.stat().st_size if file_path.is_file() else 0,
			)
		)
	targets.sort(key=lambda item: (-item.size, item.module))
	return targets


def prepare_temp_sites_path(live_sites_path: Path, temp_sites_dir: Path) -> None:
	if live_sites_path.resolve() == temp_sites_dir.resolve():
		return
	temp_sites_dir.mkdir(parents=True, exist_ok=True)
	(temp_sites_dir.parent / "logs").mkdir(parents=True, exist_ok=True)
	for name in ("common_site_config.json", "apps.txt", "assets"):
		source, target = live_sites_path / name, temp_sites_dir / name
		if source.exists() and not target.exists():
			target.symlink_to(source)


def _create_worker_site_skeleton(
	live_sites_path: Path, temp_sites_dir: Path, source_site: str, worker_index: int, config: dict
) -> tuple[str, Path]:
	prepare_temp_sites_path(live_sites_path, temp_sites_dir)
	target_site = f"{source_site}-worker-{worker_index}-{secrets.token_hex(4)}"
	target_config = dict(config)
	if isinstance(host_name := target_config.get("host_name"), str) and source_site in host_name:
		target_config["host_name"] = host_name.replace(source_site, target_site, 1)
	target_dir = temp_sites_dir / target_site
	for subdir in ("public/files", "private/files", "private/backups", "locks", "logs"):
		(target_dir / subdir).mkdir(parents=True, exist_ok=True)
	(target_dir / "site_config.json").write_text(json.dumps(target_config, indent=1), encoding="utf-8")
	return target_site, target_dir


def _load_source_configs(live_sites_path: Path, source_site: str) -> tuple[dict, dict]:
	config_path = live_sites_path / source_site / "site_config.json"
	if not config_path.is_file():
		raise click.UsageError(f"Site config not found for '{source_site}': {config_path}")
	raw = json.loads(config_path.read_text(encoding="utf-8"))
	merged = frappe.get_site_config(
		sites_path=str(live_sites_path), site_path=str(live_sites_path / source_site)
	)
	return raw, merged


@contextmanager
def _root_connection(live_sites_path: Path, site: str, db_type: str, root_creds: dict[str, str | None]):
	if db_type == "mariadb":
		from frappe.database.mariadb.setup_db import get_root_connection
	else:
		from frappe.database.postgres.setup_db import get_root_connection

	frappe.init(site, sites_path=str(live_sites_path))
	if root_creds.get("login"):
		frappe.flags.root_login = root_creds["login"]
	if root_creds.get("password") is not None:
		frappe.flags.root_password = root_creds["password"]

	conn = get_root_connection()
	root_creds["login"] = frappe.flags.root_login
	root_creds["password"] = frappe.flags.root_password
	try:
		yield conn
	finally:
		conn.close()
		frappe.destroy()


def clone_sqlite_worker_site(
	live_sites_path: Path, temp_sites_dir: Path, source_site: str, worker_index: int
) -> WorkerSite:
	source_dir = live_sites_path / source_site
	config_path = source_dir / "site_config.json"
	if not config_path.is_file():
		raise click.UsageError(f"Site config not found for '{source_site}': {config_path}")

	config = json.loads(config_path.read_text(encoding="utf-8"))
	source_db_dir = source_dir / "db"
	source_db = source_db_dir / f"{config.get('db_name') or source_site}.db"
	if (
		source_db_dir.is_symlink()
		or source_db.is_symlink()
		or not source_db.is_file()
		or source_db.resolve().parent != source_db_dir.resolve()
	):
		raise click.UsageError(f"SQLite database not found for '{source_site}': {source_db}")

	target_db_name = f"_{secrets.token_hex(8)}"
	target_site, target_dir = _create_worker_site_skeleton(
		live_sites_path, temp_sites_dir, source_site, worker_index, {**config, "db_name": target_db_name}
	)
	target_db_dir = target_dir / "db"
	target_db_dir.mkdir(mode=0o700, exist_ok=True)
	target_db = target_db_dir / f"{target_db_name}.db"

	with (
		closing(sqlite3.connect(f"{source_db.as_uri()}?mode=ro", uri=True)) as src,
		closing(sqlite3.connect(target_db)) as dst,
	):
		dst.execute("PRAGMA synchronous=OFF")
		dst.execute("PRAGMA journal_mode=OFF")
		src.backup(dst)

	return WorkerSite(
		name=target_site,
		sites_path=temp_sites_dir,
		db_type="sqlite",
		db_name=target_db_name,
		is_ephemeral=True,
	)


def _find_binary(*names: str) -> str:
	for name in names:
		if path := shutil.which(name):
			return path
	raise click.UsageError(f"Required executable not found in PATH: {', '.join(names)}")


def _start_ephemeral_redis() -> tuple[str, subprocess.Popen]:
	redis_bin = _find_binary("redis-server")
	# A socket costs a quarter less than TCP for each of the many small commands. Redis removes it on exit.
	socket_path = tempfile.mktemp(prefix="frappe-redis-", suffix=".sock")
	proc = subprocess.Popen(
		[
			redis_bin,
			"--port",
			"0",
			"--unixsocket",
			socket_path,
			"--save",
			"",
			"--appendonly",
			"no",
			"--loglevel",
			"warning",
		],
		stdout=subprocess.DEVNULL,
		stderr=subprocess.PIPE,
	)
	deadline = time.monotonic() + 5.0
	while time.monotonic() < deadline:
		if proc.poll() is not None:
			err = (proc.stderr.read().decode("utf-8", errors="replace") if proc.stderr else "").strip()
			raise click.UsageError(f"Failed to start worker redis-server: {err}")
		try:
			with socket.socket(socket.AF_UNIX) as client:
				client.connect(socket_path)
			if proc.stderr:
				proc.stderr.close()
			return f"unix://{socket_path}", proc
		except OSError:
			time.sleep(0.02)
	_terminate_processes([proc])
	if proc.stderr:
		proc.stderr.close()
	raise click.UsageError("Timed out waiting for worker redis-server.")


def _attach_ephemeral_redis(worker_sites: list[WorkerSite]) -> None:
	for index, ws in enumerate(worker_sites):
		if not ws.is_ephemeral:
			continue
		redis_url, proc = _start_ephemeral_redis()
		worker_sites[index] = replace(ws, redis_process=proc)
		config_path = ws.sites_path / ws.name / "site_config.json"
		config = json.loads(config_path.read_text(encoding="utf-8"))
		config["redis_cache"] = redis_url
		config_path.write_text(json.dumps(config, indent=1), encoding="utf-8")


def _mariadb_connection_args(conf: dict) -> list[str]:
	if socket := conf.get("db_socket"):
		return ["--socket", str(socket)]
	args: list[str] = []
	if host := conf.get("db_host"):
		args.extend(["--host", str(host)])
	if port := conf.get("db_port"):
		args.extend(["--port", str(port)])
	return args


def _filter_mariadb_dump(src_stream, dst_stream) -> None:
	for line in src_stream:
		if SANDBOX_MODE_RE.match(line):
			continue
		if b"DEFINER=" in line:
			line = DEFINER_RE.sub(b"", line)
		dst_stream.write(line)


def _clone_mariadb_worker_sites(
	live_sites_path: Path,
	temp_sites_dir: Path,
	tmp_dir: Path,
	source_site: str,
	count: int,
	worker_sites: list[WorkerSite],
	root_creds: dict[str, str | None],
) -> None:
	from frappe.database.db_manager import DbManager

	source_config, merged_conf = _load_source_configs(live_sites_path, source_site)
	dump_bin = _find_binary("mariadb-dump", "mysqldump")
	client_bin = _find_binary("mariadb", "mysql")
	conn_args = _mariadb_connection_args(merged_conf)

	source_db = merged_conf.get("db_name")
	source_user = merged_conf.get("db_user") or source_db
	source_password = merged_conf.get("db_password")
	if not source_db or source_password is None:
		raise click.UsageError(f"Missing db_name or db_password in site config for '{source_site}'.")

	dump_path = tmp_dir / "source.sql"
	proc = subprocess.Popen(
		[
			dump_bin,
			*conn_args,
			f"--user={source_user}",
			"--single-transaction",
			"--quick",
			"--routines",
			"--triggers",
			"--no-tablespaces",
			source_db,
		],
		stdout=subprocess.PIPE,
		env={**os.environ, "MYSQL_PWD": source_password},
	)
	assert proc.stdout is not None
	try:
		with dump_path.open("wb") as dump_file:
			_filter_mariadb_dump(proc.stdout, dump_file)
		if proc.wait() != 0:
			raise subprocess.CalledProcessError(proc.returncode, proc.args)
	finally:
		if proc.poll() is None:
			proc.terminate()
			proc.wait()

	restore_jobs: list[tuple[str, str]] = []
	with _root_connection(live_sites_path, source_site, "mariadb", root_creds) as root_conn:
		dbman = DbManager(root_conn)
		for index in range(2, count + 2):
			target_db = f"_{secrets.token_hex(8)}"
			target_password = secrets.token_urlsafe(24)
			target_site, _ = _create_worker_site_skeleton(
				live_sites_path,
				temp_sites_dir,
				source_site,
				index,
				{**source_config, "db_name": target_db, "db_user": target_db, "db_password": target_password},
			)
			worker_sites.append(
				WorkerSite(
					name=target_site,
					sites_path=temp_sites_dir,
					db_type="mariadb",
					db_name=target_db,
					db_user=target_db,
					is_ephemeral=True,
				)
			)
			dbman.create_user(target_db, target_password)
			dbman.create_database(target_db)
			dbman.grant_all_privileges(target_db, target_db)
			restore_jobs.append((target_db, target_password))
		dbman.flush_privileges()

	def _restore(job: tuple[str, str]) -> None:
		target_db, target_password = job
		with dump_path.open("rb") as dump_file:
			subprocess.run(
				[client_bin, *conn_args, f"--user={target_db}", target_db],
				stdin=dump_file,
				env={**os.environ, "MYSQL_PWD": target_password},
				check=True,
			)

	with ThreadPoolExecutor(max_workers=len(restore_jobs)) as pool:
		for future in [pool.submit(_restore, job) for job in restore_jobs]:
			future.result()


def _clone_throwaway_worker_sites(
	live_sites_path: Path,
	temp_sites_dir: Path,
	source_site: str,
	command: list[str],
	count: int,
	worker_sites: list[WorkerSite],
) -> None:
	"""Give each worker a copy of the whole database server, made by `command <count>`, which prints
	a line with a JSON list of the site config of each copy. The owner of that server also stops the copies."""
	source_config, _merged = _load_source_configs(live_sites_path, source_site)
	result = subprocess.run([*command, str(count)], stdout=subprocess.PIPE, text=True, check=True)
	servers = json.loads(next(line for line in result.stdout.splitlines() if line.startswith("[")))
	for index, server in enumerate(servers, start=2):
		# Cache keys start with the database name, which is the same in every copy.
		redis_url, redis_process = _start_ephemeral_redis()
		config = {**source_config, **server, "redis_cache": redis_url}
		target_site, _dir = _create_worker_site_skeleton(
			live_sites_path, temp_sites_dir, source_site, index, config
		)
		worker_sites.append(
			WorkerSite(
				name=target_site,
				sites_path=temp_sites_dir,
				db_type="mariadb",
				is_ephemeral=True,
				redis_process=redis_process,
			)
		)


def _clone_postgres_worker_sites(
	live_sites_path: Path,
	temp_sites_dir: Path,
	source_site: str,
	count: int,
	worker_sites: list[WorkerSite],
	root_creds: dict[str, str | None],
) -> None:
	from psycopg import sql

	from frappe.database.postgres.setup_db import _get_server_version, _set_database_owner

	source_config, merged_conf = _load_source_configs(live_sites_path, source_site)
	source_db = merged_conf.get("db_name")
	source_user = merged_conf.get("db_user") or source_db
	if not source_db:
		raise click.UsageError(f"Missing db_name in site config for '{source_site}'.")

	with _root_connection(live_sites_path, source_site, "postgres", root_creds) as root_conn:
		pg_version = _get_server_version(root_conn)
		for index in range(2, count + 2):
			target_db = f"_{secrets.token_hex(8)}"
			target_site, _ = _create_worker_site_skeleton(
				live_sites_path, temp_sites_dir, source_site, index, {**source_config, "db_name": target_db}
			)
			worker_sites.append(
				WorkerSite(
					name=target_site,
					sites_path=temp_sites_dir,
					db_type="postgres",
					db_name=target_db,
					is_ephemeral=True,
				)
			)
			try:
				root_conn.execute_query(
					sql.SQL("CREATE DATABASE {} WITH TEMPLATE {}").format(
						sql.Identifier(target_db), sql.Identifier(source_db)
					)
				)
			except Exception as error:
				if "is being accessed by other users" in str(error):
					raise click.UsageError(
						f"Cannot clone PostgreSQL database '{source_db}' while other connections are active "
						f"(stop bench start / workers on '{source_site}' and retry)."
					) from error
				raise
			if source_user:
				_set_database_owner(root_conn, target_db, source_user, pg_version)


def _preseed_test_database(site: str, sites_path: Path, apps: list[str]) -> None:
	from frappe.testing.environment import IntegrationTestPreparation
	from frappe.tests.utils import set_test_password_rounds, toggle_test_mode

	frappe.init(site, sites_path=str(sites_path))
	try:
		toggle_test_mode(True)
		set_test_password_rounds(True)
		frappe.connect()
		prep = IntegrationTestPreparation(cfg=TestConfig())
		for app_name in apps:
			prep(None, app_name, "integration")
		frappe.db.commit()  # nosemgrep
	finally:
		frappe.destroy()


def seed_from_imports(site: str, modules: list[str], before_tests_apps: list[str]) -> None:
	"""Leave in the database what every worker would otherwise create for itself: the records of the
	`before_tests` hooks, and those that test modules create when they are imported."""
	from frappe.testing import meta_cache
	from frappe.tests.utils import set_test_password_rounds, toggle_test_mode

	if before_tests_apps:
		_preseed_test_database(site, Path("."), before_tests_apps)
	frappe.init(site)
	toggle_test_mode(True)
	set_test_password_rounds(True)
	meta_cache.enable()
	frappe.connect()
	frappe.utils.scheduler.disable_scheduler()
	for module in modules:
		try:
			importlib.import_module(module)
		except (Exception, unittest.SkipTest):
			# The worker that runs this module reports the error.
			frappe.db.rollback()
	frappe.db.commit()  # nosemgrep


def _run_seed_process(site: str, sites_path: Path, modules: list[str], before_tests_apps: list[str]) -> None:
	"""Seed in a process of its own, so no module state reaches the parent."""
	start = time.monotonic()
	code = (
		"import json, os, sys; from frappe.testing.parallel import seed_from_imports; "
		"seed_from_imports(**json.load(sys.stdin)); sys.stdout.flush(); os._exit(0)"
	)
	payload = {"site": site, "modules": modules, "before_tests_apps": before_tests_apps}
	subprocess.run(
		[sys.executable, "-c", code], cwd=sites_path, input=json.dumps(payload), text=True, check=True
	)
	click.secho(f"Seeded the test database in {time.monotonic() - start:.1f}s", fg="cyan")


def provision_worker_sites(
	primary_site: str,
	workers: int,
	sites_path: Path,
	temp_sites_dir: Path,
	tmp_dir: Path,
	worker_sites: list[WorkerSite],
	root_creds: dict[str, str | None],
	seed_modules: list[str] | None = None,
	preseed_apps: list[str] | None = None,
) -> list[WorkerSite]:
	if not (sites_path / primary_site / "site_config.json").is_file():
		raise click.UsageError(f"Site '{primary_site}' does not exist under {sites_path}.")

	conf = frappe.get_site_config(sites_path=str(sites_path), site_path=str(sites_path / primary_site))
	if not (conf.get("allow_tests") or os.environ.get("CI")):
		raise click.UsageError(
			f"Testing is disabled for site '{primary_site}'. Enable it with: "
			f"bench --site {primary_site} set-config allow_tests true"
		)

	db_type = conf.get("db_type") or "mariadb"
	worker_sites.append(
		WorkerSite(name=primary_site, sites_path=sites_path, db_type=db_type, db_name=conf.get("db_name"))
	)
	extra = workers - 1
	if extra <= 0:
		return worker_sites

	if conf.get("test_database_is_seeded"):
		pass  # The site was provisioned with these records.
	elif seed_modules:
		_run_seed_process(primary_site, sites_path, seed_modules, preseed_apps or [])
	elif preseed_apps:
		_preseed_test_database(primary_site, sites_path, preseed_apps)

	if db_type == "sqlite":
		worker_sites.extend(
			clone_sqlite_worker_site(sites_path, temp_sites_dir, primary_site, i)
			for i in range(2, workers + 1)
		)
	elif db_type == "mariadb" and (clone_command := conf.get("test_database_clone_command")):
		_clone_throwaway_worker_sites(
			sites_path, temp_sites_dir, primary_site, clone_command, extra, worker_sites
		)
	elif db_type == "mariadb":
		_clone_mariadb_worker_sites(
			sites_path, temp_sites_dir, tmp_dir, primary_site, extra, worker_sites, root_creds
		)
	elif db_type == "postgres":
		_clone_postgres_worker_sites(
			sites_path, temp_sites_dir, primary_site, extra, worker_sites, root_creds
		)
	else:
		raise click.UsageError(f"Unsupported db_type '{db_type}' for parallel test execution.")

	_attach_ephemeral_redis(worker_sites)
	return worker_sites


def cleanup_worker_sites(
	worker_sites: list[WorkerSite],
	live_sites_path: Path,
	primary_site: str,
	root_creds: dict[str, str | None] | None = None,
) -> None:
	_terminate_processes([ws.redis_process for ws in worker_sites if ws.redis_process is not None])

	ephemeral_sites = [ws for ws in worker_sites if ws.is_ephemeral and ws.name != primary_site]
	for ws in ephemeral_sites:
		site_dir = ws.sites_path / ws.name
		if site_dir.exists() and site_dir.resolve().parent == ws.sites_path.resolve():
			shutil.rmtree(site_dir, ignore_errors=True)

	ephemeral = [ws for ws in ephemeral_sites if GENERATED_DB_NAME_RE.match(ws.db_name or "")]
	if not ephemeral:
		return

	creds = root_creds or {}
	leftovers: list[str] = []

	for db_type in ("mariadb", "postgres"):
		sites = [ws for ws in ephemeral if ws.db_type == db_type]
		if not sites:
			continue
		with _root_connection(live_sites_path, primary_site, db_type, creds) as root_conn:
			if db_type == "mariadb":
				from frappe.database.db_manager import DbManager

				dbman = DbManager(root_conn)
				for ws in sites:
					try:
						dbman.drop_database(ws.db_name)
						if ws.db_user:
							dbman.delete_user(ws.db_user, host="%")
							dbman.delete_user(ws.db_user)
					except Exception:
						leftovers.append(ws.db_name or ws.name)
				dbman.flush_privileges()
			else:
				from frappe.database.postgres.setup_db import _drop_database, _get_server_version

				version = _get_server_version(root_conn)
				for ws in sites:
					try:
						_drop_database(root_conn, ws.db_name, version)
					except Exception:
						leftovers.append(ws.db_name or ws.name)

	if leftovers:
		click.secho(f"Warning: failed to drop ephemeral test databases: {', '.join(leftovers)}", fg="yellow")


def merge_junit_xml(inputs: list[Path], output: Path) -> None:
	merged = ET.Element("testsuites")
	for path in inputs:
		raw = path.read_bytes().strip() if path.is_file() else b""
		if not raw:
			continue
		fragments = ET.fromstring(b"<fragments>" + XML_DECLARATION_RE.sub(b"", raw) + b"</fragments>")
		for fragment in fragments:
			if fragment.tag == "testsuite":
				merged.append(fragment)
			elif fragment.tag == "testsuites":
				merged.extend(fragment)
			else:
				raise ValueError(f"Unexpected JUnit root element: {fragment.tag}")

	ET.indent(merged)
	output.parent.mkdir(parents=True, exist_ok=True)
	ET.ElementTree(merged).write(output, encoding="utf-8", xml_declaration=True)


def get_active_coverage():
	"""The coverage measurement this process runs under, such as `CodeCoverage`, if any."""
	if "coverage" not in sys.modules:
		return None
	from coverage import Coverage

	return Coverage.current()


def combine_worker_coverage(
	data_files: list[Path],
	app: str | None,
	outfile: str = "coverage.xml",
	combined_data_file: Path | None = None,
) -> None:
	existing = [str(path) for path in data_files if path.is_file()]
	if not existing:
		return

	if (caller := get_active_coverage()) is not None:
		# The caller measures too, and reports when it is done.
		caller.stop()
		caller.combine(data_paths=existing, keep=False)
		return

	from frappe.coverage import create_coverage

	cov = create_coverage(
		app, data_file=str(combined_data_file) if combined_data_file is not None else None, data_suffix=False
	)
	cov.erase()
	cov.combine(data_paths=existing, keep=False)
	cov.save()
	cov.xml_report(outfile=outfile)
	print("Saved Coverage")


def _terminate_processes(processes: list[subprocess.Popen]) -> None:
	for proc in processes:
		if proc.poll() is None:
			proc.terminate()
	for proc in processes:
		if proc.poll() is None:
			try:
				proc.wait(timeout=5)
			except subprocess.TimeoutExpired:
				proc.kill()
				proc.wait()


def _check_xmlrunner(junit_xml_output: str | None) -> str | None:
	if not junit_xml_output:
		return None
	try:
		import xmlrunner
	except ImportError:
		print("xmlrunner not found. Please install it to use XML output.")
		return None
	return junit_xml_output


def _discover_targets(
	site: str,
	sites_path: Path,
	app: str | None,
	module: str | None,
	doctype: str | None,
	doctype_list_path: str | None,
	module_def: str | None,
	module_list_path: str | None = None,
) -> list[ModuleTarget]:
	if module:
		return [ModuleTarget(app=app or module.split(".")[0], module=module)]
	if module_list_path:
		return load_module_list(module_list_path, app=app)
	try:
		frappe.init(site, sites_path=str(sites_path))
		if doctype or doctype_list_path:
			from frappe.commands.testing import _load_doctype_list

			if not frappe.db:
				frappe.connect()
			doctypes = _load_doctype_list(doctype_list_path) if doctype_list_path else [doctype]
			return discover_doctype_test_modules(doctypes, app=app)
		if module_def:
			from frappe.commands.testing import _get_doctypes_for_module_def

			if not frappe.db:
				frappe.connect()
			return discover_doctype_test_modules(_get_doctypes_for_module_def(app, module_def), app=app)
		return discover_app_test_modules([app] if app else frappe.get_installed_apps())
	finally:
		if getattr(frappe.local, "db", None) is not None:
			frappe.db.rollback()
			frappe.destroy()


def run_parallel(
	*,
	site: str,
	workers: int,
	app: str | None = None,
	module: str | None = None,
	doctype: str | None = None,
	module_def: str | None = None,
	verbose: bool = False,
	tests: tuple = (),
	force: bool = False,
	coverage: bool = False,
	junit_xml_output: str | None = None,
	doctype_list_path: str | None = None,
	module_list_path: str | None = None,
	failfast: bool = False,
	case: str | None = None,
	skip_before_tests: bool = False,
	selected_categories: list[str] | None = None,
	lightmode: bool = False,
	test_service=None,
	shard: tuple[int, int] | None = None,
	retries: int = 0,
	timings_path: str | None = None,
	write_timings: str | None = None,
	stop_after_failure: bool = False,
	targets: list[ModuleTarget] | None = None,
) -> bool:
	if sum(arg is not None for arg in (doctype, doctype_list_path, module_def, module, module_list_path)) > 1:
		raise click.UsageError(
			"Error: The following arguments are mutually exclusive: "
			"doctype, doctype_list_path, module_def, module, and module_list_path. Please specify only one of these."
		)
	if force:
		raise click.UsageError("--force cannot be used with parallel test execution.")
	if case:
		click.secho("Falling back to serial execution for --case.", fg="yellow")
		return False

	sites_path = Path(getattr(frappe.local, "sites_path", ".")).resolve()
	if targets is None:
		targets = _discover_targets(
			site, sites_path, app, module, doctype, doctype_list_path, module_def, module_list_path
		)
	if timings_path:
		targets = apply_module_timings(targets, load_module_timings(timings_path))
	if shard is not None:
		targets = select_shard(targets, shard[0], shard[1])
	if not timings_path:
		# Only the order and the parts come from the site. Jobs that share out the tests may not see the same timings.
		targets = apply_module_timings(targets, _load_site_timings(sites_path / site))
	if not targets:
		click.secho("No test modules matched.", fg="yellow")
		return True
	if len(targets) <= 1:
		click.secho("Only one test module matched; falling back to serial execution.", fg="yellow")
		return False

	junit_xml_output = _check_xmlrunner(junit_xml_output)
	start_time = time.monotonic()

	with tempfile.TemporaryDirectory(prefix="frappe-parallel-tests-") as tmp:
		tmp_dir = Path(tmp)
		worker_sites: list[WorkerSite] = []
		root_creds: dict[str, str | None] = {}
		processes: list[subprocess.Popen] = []
		log_files = []
		worker_files = []
		printed_workers: set[int] = set()
		exit_code = 0

		is_main_thread = threading.current_thread() is threading.main_thread()
		previous_sigterm = signal.getsignal(signal.SIGTERM) if is_main_thread else None
		if is_main_thread:
			signal.signal(signal.SIGTERM, lambda _s, _f: (_ for _ in ()).throw(KeyboardInterrupt))

		try:
			target_apps = sorted({t.app for t in targets})
			runs_before_tests = (
				not lightmode
				and not skip_before_tests
				and (not selected_categories or "integration" in {c.lower() for c in selected_categories})
			)
			is_frappe_only = target_apps == ["frappe"]
			provision_worker_sites(
				site,
				min(workers, len(targets)),
				sites_path,
				sites_path,
				tmp_dir,
				worker_sites,
				root_creds,
				# Another app's hooks can also set up the process, so its workers run them again.
				preseed_apps=target_apps if runs_before_tests else None,
				seed_modules=None if is_frappe_only else list(dict.fromkeys(t.module for t in targets)),
			)
			click.secho(
				f"Running {len(targets)} test modules across {len(worker_sites)} workers",
				fg="cyan",
				bold=True,
			)
			WorkQueue(tmp_dir).initialize(targets)

			for wid, ws in enumerate(worker_sites):
				files = {
					"site": ws.name,
					"junit": tmp_dir / f"worker-{wid}.junit.xml" if junit_xml_output else None,
					"cov": tmp_dir / f"coverage-{wid}" if coverage else None,
					"summary": tmp_dir / f"worker-{wid}.summary.json",
					"log": tmp_dir / f"worker-{wid}.log",
				}
				worker_files.append(files)
				spec = WorkerSpec(
					worker_id=wid,
					site=ws.name,
					sites_path=".",
					queue_dir=str(tmp_dir),
					app=app,
					verbose=verbose,
					tests=list(tests),
					failfast=failfast,
					skip_before_tests=skip_before_tests or (is_frappe_only and runs_before_tests),
					selected_categories=list(selected_categories or ()),
					lightmode=lightmode,
					test_service=test_service.cli_name if test_service is not None else None,
					coverage=coverage,
					coverage_file=str(files["cov"]) if files["cov"] else None,
					junit_xml_output=str(files["junit"]) if files["junit"] else None,
					summary_file=str(files["summary"]),
					retries=retries,
					stop_after_failure=stop_after_failure,
				)
				spec_path = tmp_dir / f"worker-{wid}.spec.json"
				spec_path.write_text(json.dumps(asdict(spec)), encoding="utf-8")
				log_handle = files["log"].open("wb")
				log_files.append(log_handle)
				processes.append(
					subprocess.Popen(
						_worker_command(spec_path, app, coverage),
						cwd=str(ws.sites_path),
						stdout=log_handle,
						stderr=subprocess.STDOUT,
					)
				)

			remaining = list(enumerate(processes))
			while remaining:
				still_running = []
				for wid, proc in remaining:
					if (rc := proc.poll()) is None:
						still_running.append((wid, proc))
						continue
					exit_code = 1 if rc != 0 else exit_code
					log_files[wid].close()
					_print_worker_log(wid, worker_files[wid])
					printed_workers.add(wid)
				if still_running:
					time.sleep(0.1)
				remaining = still_running

			if junit_xml_output:
				merge_junit_xml([f["junit"] for f in worker_files if f["junit"]], Path(junit_xml_output))
			if write_timings:
				write_module_timings([f["summary"] for f in worker_files], Path(write_timings))
			if coverage:
				combined_cov = (
					Path(os.environ["COVERAGE_FILE"])
					if os.environ.get("COVERAGE_FILE")
					else tmp_dir / ".coverage.combined"
				)
				combine_worker_coverage(
					[f["cov"] for f in worker_files if f["cov"]],
					app,
					combined_data_file=combined_cov,
				)
			_print_summary(
				[f["summary"] for f in worker_files], time.monotonic() - start_time, exit_code == 0
			)
		finally:
			if is_main_thread and previous_sigterm is not None:
				signal.signal(signal.SIGTERM, previous_sigterm)
			for handle in log_files:
				if not handle.closed:
					handle.flush()
			for wid, files in enumerate(worker_files):
				if wid not in printed_workers:
					_print_worker_log(wid, files)
			_terminate_processes(processes)
			for handle in log_files:
				if not handle.closed:
					handle.close()
			cleanup_worker_sites(worker_sites, sites_path, site, root_creds=root_creds)

	if exit_code:
		sys.exit(exit_code)
	return True


def _print_worker_log(wid: int, files: dict) -> None:
	click.secho(f"\n=== Worker {wid} ({files['site']}) ===", fg="cyan", bold=True)
	if files["log"].is_file():
		sys.stdout.write(files["log"].read_text(encoding="utf-8", errors="replace"))
		sys.stdout.flush()


def _print_summary(summary_parts: list[Path], wall_seconds: float, passed: bool) -> None:
	totals = {"modules_run": 0, "tests_run": 0, "failures": 0, "errors": 0, "skipped": 0}
	for path in summary_parts:
		if path.is_file():
			data = json.loads(path.read_text(encoding="utf-8"))
			for key in totals:
				totals[key] += data.get(key, 0)

	click.secho(
		f"\nParallel test summary ({'OK' if passed else 'FAILED'}): {totals['tests_run']} tests across "
		f"{totals['modules_run']} modules in {wall_seconds:.2f}s "
		f"(failures={totals['failures']}, errors={totals['errors']}, skipped={totals['skipped']})",
		fg="green" if passed else "red",
		bold=True,
	)


def _reset_module_state(site: str, sites_path: str) -> None:
	for attr in (
		"request",
		"monitor",
		"outgoing_email_account",
		"system_settings",
		"website_settings",
	):
		if hasattr(frappe.local, attr):
			delattr(frappe.local, attr)
	if getattr(frappe.local, "site", None) != site or getattr(frappe.local, "db", None) is None:
		frappe.init(site, sites_path=sites_path)
		frappe.connect()
	else:
		frappe.db.rollback()
	if getattr(frappe.local, "session", None) and frappe.session.user != "Administrator":
		# nosemgrep: frappe-semgrep-rules.rules.security.frappe-setuser
		frappe.set_user("Administrator")
	frappe.clear_cache()
	if getattr(frappe.local, "db", None) is not None:
		try:
			frappe.get_installed_apps(_ensure_on_bench=True)
		except Exception:
			pass


def _load_lightmode_module_suite(module_name: str, params: TestParameters):
	from frappe.testing.loader import FrappeTestLoader

	loader = FrappeTestLoader()
	loader.params = params
	loader.testsuite = loader.suiteClass()
	loader.load_testsuites_in_pymodule([importlib.import_module(module_name)])
	return loader.testsuite


_COVERAGE_BOOTSTRAP = """\
import importlib.util, json, os, sys

spec = json.loads(open(sys.argv[1], encoding="utf-8").read())
ms = importlib.util.spec_from_file_location("_frappe_cov", sys.argv[2])
cov_mod = importlib.util.module_from_spec(ms)
ms.loader.exec_module(cov_mod)
with cov_mod.CodeCoverage(
	True, spec["app"], data_file=spec["coverage_file"], generate_xml=False, source_path=sys.argv[3]
):
	from frappe.testing.parallel import _run_worker_from_spec

	exit_code = _run_worker_from_spec(spec, coverage_started=True)

sys.stdout.flush()
sys.stderr.flush()
os._exit(exit_code)
"""


def _worker_command(spec_path: Path, app: str | None, coverage: bool) -> list[str]:
	if not coverage:
		return [sys.executable, "-u", "-m", "frappe.testing.parallel", "--spec", str(spec_path)]
	cov_module_path = Path(frappe.__file__).resolve().with_name("coverage.py")
	source_path = os.path.realpath(frappe.get_app_source_path(app or "frappe"))
	return [
		sys.executable,
		"-u",
		"-c",
		_COVERAGE_BOOTSTRAP,
		str(spec_path),
		str(cov_module_path),
		source_path,
	]


def _run_worker_from_spec(spec_dict: dict, coverage_started: bool = False) -> int:
	return run_worker(WorkerSpec(**spec_dict), coverage_started=coverage_started)


def run_worker(spec: WorkerSpec, coverage_started: bool = False) -> int:
	from frappe.coverage import CodeCoverage
	from frappe.testing import TestRunner, discover_module_tests, meta_cache
	from frappe.testing.environment import _cleanup_after_tests, _initialize_test_environment
	from frappe.testing.result import FrappeTestResult
	from frappe.tests.utils.generators import _clear_test_log
	from frappe.tests.utils.test_capabilities import TestService

	logging.getLogger("frappe.testing").setLevel(logging.DEBUG if spec.verbose else logging.INFO)
	test_service = TestService.from_cli_name(spec.test_service) if spec.test_service else None
	test_config = TestConfig(
		failfast=spec.failfast,
		tests=tuple(spec.tests),
		selected_categories=spec.selected_categories,
		skip_before_tests=spec.skip_before_tests,
		test_service=test_service,
	)

	queue = WorkQueue(Path(spec.queue_dir))
	targets = queue.load_targets()
	counts = {"modules_run": 0, "tests_run": 0, "failures": 0, "errors": 0, "skipped": 0}
	module_timings: dict[str, float] = {}
	passed = True
	env_initialized = False
	xml_output_file = None
	xml_runner = None

	def _record(result) -> bool:
		counts["tests_run"] += result.testsRun
		counts["skipped"] += len(result.skipped)
		if not result.wasSuccessful() and spec.retries > 0:
			result = retry_failed_tests(result, spec.retries, failfast=spec.failfast)
		counts["failures"] += len(result.failures)
		counts["errors"] += len(result.errors)
		return result.wasSuccessful()

	with CodeCoverage(
		spec.coverage and not coverage_started,
		spec.app,
		data_file=spec.coverage_file,
		generate_xml=False,
	):
		try:
			frappe.init(spec.site, sites_path=spec.sites_path)
			_clear_test_log()
			if spec.app and spec.app != "frappe":
				# Framework tests also change what a meta is made of by patching code.
				meta_cache.enable()
			_initialize_test_environment(spec.site, test_config)
			env_initialized = True

			if spec.junit_xml_output:
				try:
					import xmlrunner

					xml_output_file = Path(spec.junit_xml_output).open("wb")
					xml_runner = xmlrunner.XMLTestRunner(output=xml_output_file)
				except ImportError:
					print("xmlrunner not found. Please install it to use XML output.")

			runner = TestRunner(verbosity=2 if spec.verbose else 1, tb_locals=True, cfg=test_config)
			prepared_categories: set[tuple[str, str]] = set()
			original_prepare = runner._prepare_category

			def prepare_once(category, suite, app_name):
				key = (app_name, category.lower())
				if key not in prepared_categories:
					prepared_categories.add(key)
					original_prepare(category, suite, app_name)

			runner._prepare_category = prepare_once

			while (item := queue.take_next(targets)) is not None:
				counts["modules_run"] += 1
				module_ok = True
				module_start = time.monotonic()
				try:
					if spec.lightmode:
						params = TestParameters(
							site=spec.site,
							app=item["app"],
							module=item["module"],
							verbose=spec.verbose,
							tests=tuple(spec.tests),
							failfast=spec.failfast,
							test_service=test_service,
						)
						active_runner = xml_runner or unittest.TextTestRunner(
							verbosity=2 if spec.verbose else 1,
							failfast=spec.failfast,
							resultclass=FrappeTestResult,
						)
						suite = _load_lightmode_module_suite(item["module"], params)
						module_ok = _record(active_runner.run(take_part(suite, item["part"])))
					else:
						runner.per_app_categories.clear()
						discover_module_tests([item["module"]], runner, item["app"])
						for _app_name, _category, suite in runner.iterRun():
							if not _record((xml_runner or runner).run(take_part(suite, item["part"]))):
								module_ok = False
				except Exception:
					traceback.print_exc()
					counts["errors"] += 1
					module_ok = False
				finally:
					module_timings[f"{item['module']} {item['part']}".rstrip()] = round(
						time.monotonic() - module_start, 3
					)
					_reset_module_state(spec.site, spec.sites_path)

				if not module_ok:
					passed = False
					if spec.failfast or spec.stop_after_failure:
						queue.signal_stop()
						break
		finally:
			if env_initialized:
				try:
					_cleanup_after_tests()
				except Exception:
					traceback.print_exc()
			if xml_output_file is not None:
				xml_output_file.flush()
				xml_output_file.close()

	if spec.summary_file:
		Path(spec.summary_file).write_text(
			json.dumps({**counts, "site": spec.site, "passed": passed, "module_timings": module_timings}),
			encoding="utf-8",
		)

	return 0 if passed else 1


def _main() -> int:
	parser = argparse.ArgumentParser(description="Frappe parallel test worker")
	parser.add_argument("--spec", type=Path, required=True)
	return run_worker(WorkerSpec(**json.loads(parser.parse_args().spec.read_text(encoding="utf-8"))))


if __name__ == "__main__":
	exit_code = _main()
	sys.stdout.flush()
	sys.stderr.flush()
	os._exit(exit_code)
