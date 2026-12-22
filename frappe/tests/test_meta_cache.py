from unittest.mock import patch

import frappe
from frappe.custom.doctype.property_setter.property_setter import make_property_setter
from frappe.query_builder.utils import db_type_is
from frappe.testing import meta_cache
from frappe.tests import IntegrationTestCase
from frappe.tests.test_query_builder import run_only_if


class TestMetaCache(IntegrationTestCase):
	def setUp(self):
		super().setUp()
		self.enterContext(patch.dict(meta_cache._metas, clear=True))

	@run_only_if(db_type_is.MARIADB)
	def test_meta_is_reused_until_a_row_it_is_made_of_changes(self):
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
