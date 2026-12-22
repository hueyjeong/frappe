from contextlib import contextmanager
from unittest.mock import patch

import frappe
from frappe.custom.doctype.property_setter.property_setter import make_property_setter
from frappe.database.database import Database
from frappe.query_builder.utils import db_type_is
from frappe.testing import meta_cache
from frappe.tests import IntegrationTestCase
from frappe.tests.test_query_builder import run_only_if


class TestMetaCache(IntegrationTestCase):
	def setUp(self):
		super().setUp()
		self.enterContext(patch.dict(meta_cache._metas, clear=True))
		self.enterContext(patch.object(meta_cache, "_watch", None))

	@contextmanager
	def watch_writes(self):
		watch = meta_cache.WriteWatch()
		execute_query = Database.execute_query

		def execute(connection, query, values=None):
			watch.see(connection, str(query))
			return execute_query(connection, query, values)

		with (
			patch.object(meta_cache, "_watch", watch),
			patch.object(Database, "execute_query", execute),
		):
			yield

	@run_only_if(db_type_is.MARIADB)
	def test_meta_is_reused_until_a_row_it_is_made_of_changes(self):
		self.check_reuse()

	@run_only_if(db_type_is.MARIADB)
	def test_only_writer_needs_no_query_until_it_writes(self):
		with self.watch_writes():
			meta_cache.load_meta("ToDo")
			with self.assertQueryCount(0):
				meta_cache.load_meta("ToDo")
			self.check_reuse()

			# The savepoint is undone after a write, and then the whole transaction.
			frappe.db.savepoint("before_change")
			make_property_setter("ToDo", "status", "reqd", 1, "Check")
			meta_cache.load_meta("ToDo")
			frappe.db.rollback(save_point="before_change")
			self.assertFalse(meta_cache.load_meta("ToDo").get_field("status").reqd)

	def test_another_process_on_the_site_ends_the_watch(self):
		with patch.object(meta_cache, "_watch", meta_cache.WriteWatch()):
			meta_cache._stop_watch_for_other_writers("subprocess.Popen", ("git", ["git", "log"], None, None))
			self.assertIsNotNone(meta_cache._watch)
			meta_cache._stop_watch_for_other_writers(
				"subprocess.Popen", ("bench", ["bench", "migrate"], None, None)
			)
			self.assertIsNone(meta_cache._watch)

	def check_reuse(self):
		meta_cache.load_meta("ToDo")
		built = dict(meta_cache._metas)
		reused = meta_cache.load_meta("ToDo")
		self.assertEqual(meta_cache._metas, built)
		self.assertEqual(reused.as_dict(), frappe.get_meta("ToDo").as_dict())

		make_property_setter("ToDo", "status", "reqd", 1, "Check")
		self.assertEqual(meta_cache.load_meta("ToDo").get_field("status").reqd, 1)

		frappe.db.rollback()
		self.assertFalse(meta_cache.load_meta("ToDo").get_field("status").reqd)

	@run_only_if(db_type_is.MARIADB)
	def test_change_to_a_meta_does_not_reach_the_next_caller(self):
		meta_cache.load_meta("ToDo").get_field("status").reqd = 1
		self.assertFalse(meta_cache.load_meta("ToDo").get_field("status").reqd)
