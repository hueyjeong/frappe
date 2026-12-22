"""Metas that outlive `frappe.clear_cache()` in a test process.

Test suites clear the whole cache around every test, and rebuilding the metas a test needs can take
longer than the test. Here a rebuild first checksums the rows a meta is made of, and reuses the
last meta built from the same rows."""

import pickle
import re
import sys

import frappe
from frappe.model import meta

META_TABLES = {
	"DocType": "name",
	"DocField": "parent",
	"DocPerm": "parent",
	"DocType Action": "parent",
	"DocType Link": "parent",
	"DocType State": "parent",
	"Custom Field": "dt",
	"Custom DocPerm": "parent",
	"Property Setter": "doc_type",
}

META_WRITE = re.compile(rf"\btab({'|'.join(META_TABLES)})\b")

_metas: dict[tuple[str, str], tuple[tuple, bytes]] = {}
_checksum_queries: dict[str, str] = {}
_watch: "WriteWatch | None" = None


class WriteWatch:
	"""Knows when a statement of this process may have changed the rows metas are made of."""

	def __init__(self):
		self.generation = 0
		self.has_uncommitted = False
		self.connection = None
		self.checked: dict[tuple[str, str], int] = {}

	def see(self, connection, query: str) -> None:
		if connection is not self.connection:
			# What the last connection left uncommitted may be gone.
			self.connection = connection
			self.generation += 1
		statement = query.lstrip()[:8].lower()
		if statement.startswith("select"):
			return
		if statement == "rollback":
			self.generation += self.has_uncommitted
			self.has_uncommitted = self.has_uncommitted and "savepoint" in query
		elif statement.startswith("commit"):
			self.has_uncommitted = False
		elif META_WRITE.search(query):
			self.generation += 1
			self.has_uncommitted = True


def enable(is_only_writer: bool = False) -> None:
	"""Reuse metas for the rest of this process. Only MariaDB is supported.

	When no other process writes to the database, most checksums are skipped too."""
	meta.load_meta = load_meta
	if is_only_writer:
		_watch_writes()


def _watch_writes() -> None:
	from frappe.database.database import Database

	global _watch
	_watch = WriteWatch()
	execute_query = Database.execute_query

	def execute(self, query, values=None):
		if _watch:
			_watch.see(self, str(query))
		return execute_query(self, query, values)

	Database.execute_query = execute
	sys.addaudithook(_stop_watch_for_other_writers)


def _stop_watch_for_other_writers(event: str, args: tuple) -> None:
	global _watch
	if _watch and event == "subprocess.Popen" and re.search("bench|frappe|pilot", str(args[1])):
		_watch = None


def load_meta(doctype):
	if frappe.db.db_type != "mariadb" or frappe.flags.in_install or frappe.flags.in_migrate:
		return meta.Meta(doctype)

	key = (frappe.local.site, doctype)
	known = _metas.get(key)
	if known and _watch and _watch.checked.get(key) == _watch.generation:
		return pickle.loads(known[1])

	checksum = frappe.db.sql(_get_checksum_query(), {"doctype": doctype})
	if _watch:
		_watch.checked[key] = _watch.generation
	if known and known[0] == checksum:
		return pickle.loads(known[1])

	built = meta.Meta(doctype)
	# A copy, since callers can change the meta they get.
	_metas[key] = (checksum, pickle.dumps(built))
	return built


def _get_checksum_query() -> str:
	if query := _checksum_queries.get(frappe.local.site):
		return query

	checksums = []
	for table, fieldname in META_TABLES.items():
		columns = ", ".join(f"ifnull(`{column}`, '~')" for column in frappe.db.get_table_columns(table))
		checksums.append(
			f"(select concat(count(*), ':', ifnull(sum(crc32(concat_ws('|', {columns}))), 0))"
			f" from `tab{table}` where `{fieldname}` = %(doctype)s)"
		)
	query = _checksum_queries[frappe.local.site] = f"select {', '.join(checksums)}"
	return query
