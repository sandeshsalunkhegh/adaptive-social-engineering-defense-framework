#!/bin/bash
# scripts/run_tests.sh

echo "Running all tests..."
# Ensure pytest and pytest-cov are installed: pip install pytest pytest-cov
# --cov=src: Measures coverage for the 'src' directory
# --cov-report=term-missing: Shows missing lines in the terminal report
# tests/: Specifies the directory where tests are located
pytest --cov=src --cov-report=term-missing tests/
echo "Tests finished."
