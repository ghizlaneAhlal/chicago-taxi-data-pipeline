import unittest

from streamlit.testing.v1 import AppTest


class DashboardIntegrationTest(unittest.TestCase):
    def test_app_loads_from_script_directory(self):
        app = AppTest.from_file('app.py', default_timeout=60).run()
        self.assertFalse(app.exception)
        self.assertFalse(app.error)
        self.assertEqual([tab.label for tab in app.tabs], ['Vue BI', 'Qualité des données'])


if __name__ == '__main__':
    unittest.main()
