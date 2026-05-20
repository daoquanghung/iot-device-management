import sys
import unittest
from io import StringIO

# Load and run tests
loader = unittest.TestLoader()
# Discover all test files matching test_*.py
suite = loader.discover("tests", pattern="test_*.py")
runner = unittest.TextTestRunner(verbosity=2)
result = runner.run(suite)

# Exit with appropriate code
sys.exit(0 if result.wasSuccessful() else 1)
