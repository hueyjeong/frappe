"""Metas that outlive `frappe.clear_cache()` in a test process.

Test suites clear the whole cache around every test, and rebuilding the metas a test needs can take
longer than the test. Here a rebuild first checksums the rows a meta is made of, and reuses the
last meta built from the same rows."""

import pickle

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

_metas: dict[tuple[str, str], tuple[tuple, bytes]] = {}
_checksum_queries: dict[str, str] = {}


def enable() -> None:
	"""Reuse metas for the rest of this process. Only MariaDB is supported."""
	meta.load_meta = load_meta


def load_meta(doctype):
	if frappe.db.db_type != "mariadb" or frappe.flags.in_install or frappe.flags.in_migrate:
		return meta.Meta(doctype)

	key = (frappe.local.site, doctype)
	checksum = frappe.db.sql(_get_checksum_query(), {"doctype": doctype})
	if (known := _metas.get(key)) and known[0] == checksum:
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
