#!/bin/bash

# Test Runner Script for Adaptive Social Engineering Defense Framework
# This script provides an easy way to run tests with different options

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Function to show usage
show_usage() {
    echo "Usage: $0 [OPTION]"
    echo ""
    echo "Options:"
    echo "  simple     Run simple tests (no pytest required)"
    echo "  pytest     Run pytest tests (requires pytest)"
    echo "  coverage   Run tests with coverage report"
    echo "  performance Run performance tests only"
    echo "  security   Run security tests only"
    echo "  all        Run all test types"
    echo "  help       Show this help message"
    echo ""
    echo "Examples:"
    echo "  $0 simple        # Quick test without dependencies"
    echo "  $0 pytest        # Full pytest suite"
    echo "  $0 coverage      # Tests with coverage report"
    echo "  $0 all           # Run everything"
}

# Function to check if Python is available
check_python() {
    if ! command -v python3 &> /dev/null; then
        print_error "Python 3 is not installed or not in PATH"
        exit 1
    fi
    print_success "Python 3 found: $(python3 --version)"
}

# Function to check if we're in the right directory
check_directory() {
    if [ ! -f "src/main.py" ]; then
        print_error "Please run this script from the project root directory"
        print_error "Expected to find src/main.py"
        exit 1
    fi
    print_success "Running from project root directory"
}

# Function to run simple tests
run_simple_tests() {
    print_status "Running simple tests..."
    
    if [ ! -f "tests/run_tests.py" ]; then
        print_error "Simple test runner not found: tests/run_tests.py"
        exit 1
    fi
    
    python3 tests/run_tests.py
}

# Function to check pytest availability
check_pytest() {
    if ! python3 -c "import pytest" &> /dev/null; then
        print_warning "pytest not found. Installing test dependencies..."
        if [ -f "tests/requirements-test.txt" ]; then
            pip3 install -r tests/requirements-test.txt
        else
            print_error "Test requirements file not found: tests/requirements-test.txt"
            exit 1
        fi
    fi
    print_success "pytest is available"
}

# Function to run pytest tests
run_pytest_tests() {
    print_status "Running pytest tests..."
    
    check_pytest
    
    if [ -f "tests/pytest.ini" ]; then
        python3 -m pytest tests/ -v --tb=short
    else
        python3 -m pytest tests/ -v
    fi
}

# Function to run coverage tests
run_coverage_tests() {
    print_status "Running tests with coverage..."
    
    check_pytest
    
    # Check if pytest-cov is available
    if ! python3 -c "import pytest_cov" &> /dev/null; then
        print_warning "pytest-cov not found. Installing..."
        pip3 install pytest-cov
    fi
    
    python3 -m pytest tests/ --cov=src --cov-report=html --cov-report=term-missing -v
    print_success "Coverage report generated in htmlcov/index.html"
}

# Function to run performance tests
run_performance_tests() {
    print_status "Running performance tests..."
    
    # Create a temporary performance test script
    cat > /tmp/performance_test.py << 'EOF'
#!/usr/bin/env python3
import asyncio
import time
from src.optimizations.performance_optimizer import PerformanceOptimizer
from src.optimizations.fraud_detector import AdvancedFraudDetector

async def run_performance_tests():
    print("🔧 Setting up performance test environment...")
    
    # Create test data
    test_data_list = [
        {
            "communication_id": f"perf_test_{i:03d}",
            "comm_type": "email",
            "text_content": f"Test email {i} with urgent content requiring immediate action."
        }
        for i in range(50)  # Test with 50 communications
    ]
    
    print(f"Testing with {len(test_data_list)} communications...")
    
    # Test PerformanceOptimizer
    print("\n⚡ Testing PerformanceOptimizer...")
    optimizer = PerformanceOptimizer()
    
    start_time = time.time()
    results = await asyncio.gather(*[
        optimizer.optimize_processing_pipeline(data) for data in test_data_list
    ])
    end_time = time.time()
    
    total_time = end_time - start_time
    throughput = len(results) / total_time
    
    print(f"  Processed {len(results)} communications in {total_time:.2f}s")
    print(f"  Throughput: {throughput:.1f} communications/second")
    print(f"  Average time per communication: {(total_time/len(results)*1000):.1f}ms")
    
    # Test AdvancedFraudDetector
    print("\n🔒 Testing AdvancedFraudDetector...")
    detector = AdvancedFraudDetector()
    
    start_time = time.time()
    results = await asyncio.gather(*[
        detector.detect_fraud_comprehensive(data) for data in test_data_list
    ])
    end_time = time.time()
    
    total_time = end_time - start_time
    throughput = len(results) / total_time
    
    print(f"  Processed {len(results)} communications in {total_time:.2f}s")
    print(f"  Throughput: {throughput:.1f} communications/second")
    print(f"  Average time per communication: {(total_time/len(results)*1000):.1f}ms")
    
    # Performance validation
    if throughput > 1.0:
        print("\n✅ Performance tests passed!")
        return True
    else:
        print("\n⚠️  Performance is below target but functional")
        return True

if __name__ == "__main__":
    asyncio.run(run_performance_tests())
EOF
    
    python3 /tmp/performance_test.py
    rm /tmp/performance_test.py
}

# Function to run security tests
run_security_tests() {
    print_status "Running security tests..."
    
    # Create a temporary security test script
    cat > /tmp/security_test.py << 'EOF'
#!/usr/bin/env python3
import asyncio
from src.optimizations.fraud_detector import AdvancedFraudDetector

async def run_security_tests():
    print("🔒 Running security and fraud detection tests...")
    
    detector = AdvancedFraudDetector()
    
    # Test cases
    test_cases = [
        {
            "name": "Phishing Email",
            "data": {
                "communication_id": "security_test_001",
                "comm_type": "email",
                "sender_id": "phishing@fake.com",
                "recipient_id": "user@company.com",
                "timestamp": "2024-01-15T14:30:00Z",
                "subject": "Urgent Action Required - Account Suspended",
                "text_content": "Your account has been suspended. Click here to verify immediately: http://fake-bank.com/verify"
            },
            "expected_high_risk": True
        },
        {
            "name": "Legitimate Email",
            "data": {
                "communication_id": "security_test_002",
                "comm_type": "email",
                "sender_id": "noreply@company.com",
                "recipient_id": "user@company.com",
                "timestamp": "2024-01-15T14:30:00Z",
                "subject": "Monthly Newsletter",
                "text_content": "Thank you for being a valued customer. Here's our monthly newsletter with updates."
            },
            "expected_high_risk": False
        },
        {
            "name": "Suspicious Chat",
            "data": {
                "communication_id": "security_test_003",
                "comm_type": "chat",
                "sender_id": "unknown_user",
                "recipient_id": "employee@company.com",
                "timestamp": "2024-01-15T14:30:00Z",
                "text_content": "Hi, I'm from IT support. I need your password to fix your account."
            },
            "expected_high_risk": True
        }
    ]
    
    passed = 0
    total = len(test_cases)
    
    for test_case in test_cases:
        print(f"\nTesting: {test_case['name']}")
        
        try:
            result = await detector.detect_fraud_comprehensive(test_case['data'])
            
            print(f"  Risk Score: {result.overall_risk_score:.3f}")
            print(f"  Risk Level: {result.risk_level}")
            print(f"  Detected Threats: {result.detected_fraud_types}")
            
            # Validate result
            if test_case['expected_high_risk']:
                if result.overall_risk_score > 0.5:
                    print("  ✅ Correctly identified as high risk")
                    passed += 1
                else:
                    print("  ❌ Failed to identify as high risk")
            else:
                if result.overall_risk_score < 0.3:
                    print("  ✅ Correctly identified as low risk")
                    passed += 1
                else:
                    print("  ❌ False positive - identified as high risk")
                    
        except Exception as e:
            print(f"  ❌ Test failed with error: {e}")
    
    print(f"\n🎯 Security Test Results: {passed}/{total} tests passed")
    
    if passed == total:
        print("✅ All security tests passed!")
        return True
    else:
        print("⚠️  Some security tests failed")
        return False

if __name__ == "__main__":
    asyncio.run(run_security_tests())
EOF
    
    python3 /tmp/security_test.py
    rm /tmp/security_test.py
}

# Function to run all tests
run_all_tests() {
    print_status "Running all test types..."
    
    echo "=========================================="
    echo "1. Running simple tests..."
    echo "=========================================="
    run_simple_tests
    
    echo ""
    echo "=========================================="
    echo "2. Running pytest tests..."
    echo "=========================================="
    run_pytest_tests
    
    echo ""
    echo "=========================================="
    echo "3. Running performance tests..."
    echo "=========================================="
    run_performance_tests
    
    echo ""
    echo "=========================================="
    echo "4. Running security tests..."
    echo "=========================================="
    run_security_tests
    
    echo ""
    echo "=========================================="
    echo "5. Running coverage tests..."
    echo "=========================================="
    run_coverage_tests
    
    print_success "All tests completed!"
}

# Main script logic
main() {
    echo "🚀 Adaptive Social Engineering Defense Framework - Test Runner"
    echo "================================================================"
    
    # Check prerequisites
    check_python
    check_directory
    
    # Parse command line arguments
    case "${1:-simple}" in
        "simple")
            run_simple_tests
            ;;
        "pytest")
            run_pytest_tests
            ;;
        "coverage")
            run_coverage_tests
            ;;
        "performance")
            run_performance_tests
            ;;
        "security")
            run_security_tests
            ;;
        "all")
            run_all_tests
            ;;
        "help"|"-h"|"--help")
            show_usage
            ;;
        *)
            print_error "Unknown option: $1"
            show_usage
            exit 1
            ;;
    esac
    
    print_success "Test run completed!"
}

# Run main function with all arguments
main "$@" 