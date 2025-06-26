# Test Suite for Adaptive Social Engineering Defense Framework

This directory contains comprehensive tests for all modules and features of the Adaptive Social Engineering Defense Framework.

## 📁 Test Structure

```
tests/
├── README.md                    # This file
├── pytest.ini                  # Pytest configuration
├── requirements-test.txt        # Test dependencies
├── run_tests.py                # Simple test runner (no pytest required)
├── test_runner.py              # Advanced test runner with pytest
├── test_module1_ingestion.py   # Module 1 ingestion tests
└── test_comprehensive_framework.py  # Comprehensive framework tests
```

## 🚀 Quick Start

### Option 1: Simple Test Runner (Recommended for quick testing)

The simple test runner doesn't require pytest and tests the core functionality:

```bash
# Run simple tests
python tests/run_tests.py
```

This will:
- Set up test environment
- Test module imports
- Test optimization modules
- Test async functions
- Test fraud detection
- Test performance
- Test configuration
- Test constants
- Generate a test report

### Option 2: Advanced Test Runner (Requires pytest)

For more comprehensive testing with pytest:

```bash
# Install test dependencies
pip install -r tests/requirements-test.txt

# Run advanced tests
python tests/test_runner.py
```

### Option 3: Direct pytest (For developers)

```bash
# Install test dependencies
pip install -r tests/requirements-test.txt

# Run specific test file
pytest tests/test_comprehensive_framework.py -v

# Run all tests
pytest tests/ -v

# Run tests with coverage
pytest tests/ --cov=src --cov-report=html
```

## 🧪 Test Categories

### 1. Unit Tests
- **Module Imports**: Tests that all modules can be imported correctly
- **Class Initialization**: Tests that classes initialize properly
- **Function Calls**: Tests individual function functionality

### 2. Integration Tests
- **Database Connectivity**: Tests database connection and operations
- **Kafka Connectivity**: Tests event bus connectivity
- **Module Interactions**: Tests how modules work together

### 3. Performance Tests
- **Processing Speed**: Tests processing time for communications
- **Throughput**: Tests how many communications can be processed per second
- **Concurrent Processing**: Tests parallel processing capabilities

### 4. Security Tests
- **Fraud Detection**: Tests phishing and other fraud pattern detection
- **False Positive Rate**: Tests legitimate email handling
- **Pattern Recognition**: Tests fraud pattern matching

### 5. Configuration Tests
- **Settings Loading**: Tests configuration file loading
- **Constants Validation**: Tests that all constants are defined
- **Environment Variables**: Tests environment variable handling

## 📊 Test Coverage

The test suite covers:

### Module 1: Ingestion
- ✅ Email ingestion
- ✅ Chat ingestion
- ✅ Voice/Video ingestion
- ✅ Preprocessing

### Module 2: Context Anomaly
- ✅ Context anomaly detection
- ✅ Baseline generation
- ✅ Topic drift detection

### Module 3: Content Analysis
- ✅ LLM analysis
- ✅ Sentiment analysis
- ✅ Intent recognition

### Module 4: Deepfake Authentication
- ✅ Image deepfake detection
- ✅ Voice deepfake detection
- ✅ Video deepfake detection
- ✅ Multimodal fusion

### Module 5: Fusion Decision
- ✅ Fusion engine
- ✅ Decision maker
- ✅ Score aggregation
- ✅ Threat classification
- ✅ Explainability generation

### Module 6: Monitoring Alerting
- ✅ Alert management
- ✅ Communication blocking
- ✅ Counter engagement
- ✅ SOAR integration
- ✅ User notification

### Module 7: Feedback MLOps
- ✅ Data annotation
- ✅ Human review
- ✅ Model retraining
- ✅ Performance monitoring

### Optimization Modules
- ✅ Performance optimizer
- ✅ Advanced fraud detector

## 🔧 Test Environment

The test runner automatically sets up:

### Directories Created
```
models/
├── opencv_face_detector/
├── context_baselines/
├── deepfake_detectors/
├── behavioral/
└── biometrics/

data/
├── raw_ingested_data/
├── processed_communications/
├── annotated_data/
└── processed_media/

logs/
```

### Test Files Created
- `data/test_audio.wav` - Dummy audio file
- `data/test_video.mp4` - Dummy video file
- `data/test_image.jpg` - Dummy image file
- `data/test_email.txt` - Sample phishing email

## 📈 Performance Benchmarks

The tests validate that the framework meets these performance targets:

- **Processing Speed**: < 1 second for critical communications
- **Throughput**: > 1 communication per second
- **Concurrent Processing**: 50+ concurrent tasks
- **Memory Usage**: Efficient memory management
- **Error Rate**: < 2% false positives

## 🐛 Troubleshooting

### Common Issues

1. **Import Errors**
   ```bash
   # Make sure you're in the project root
   cd /path/to/adaptive-social-engineering-defense-framework
   
   # Install dependencies
   pip install -r requirements.txt
   ```

2. **Database Connection Errors**
   ```bash
   # Set up environment variables
   export DATABASE_URL="postgresql+asyncpg://user:pass@localhost/dbname"
   ```

3. **Kafka Connection Errors**
   ```bash
   # Set up environment variables
   export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
   ```

4. **Permission Errors**
   ```bash
   # Make test runner executable
   chmod +x tests/run_tests.py
   ```

### Test Failures

If tests fail:

1. **Check Dependencies**: Ensure all required packages are installed
2. **Check Environment**: Verify environment variables are set
3. **Check Logs**: Look at the test output for specific error messages
4. **Run Individual Tests**: Test specific modules to isolate issues

## 📝 Adding New Tests

To add new tests:

1. **Create Test File**: Add `test_*.py` file in the tests directory
2. **Follow Naming Convention**: Use descriptive test names
3. **Add to Test Runner**: Update the test runner to include new tests
4. **Document**: Add test description to this README

### Example Test Structure

```python
import pytest
from unittest.mock import patch, AsyncMock

@pytest.mark.asyncio
async def test_new_feature():
    """Test description."""
    with patch('module.function', new_callable=AsyncMock) as mock_function:
        # Test setup
        test_data = {...}
        
        # Test execution
        result = await function_under_test(test_data)
        
        # Test assertions
        assert result is not None
        assert result.status == "success"
```

## 🎯 Test Results Interpretation

### Success Indicators
- ✅ All modules import successfully
- ✅ Optimization modules initialize correctly
- ✅ Async functions execute without errors
- ✅ Fraud detection identifies threats correctly
- ✅ Performance meets targets
- ✅ Configuration loads properly
- ✅ Constants are defined

### Warning Indicators
- ⚠️ Performance below target but functional
- ⚠️ Some dependencies missing but core functionality works
- ⚠️ High false positive rate in fraud detection

### Failure Indicators
- ❌ Module import failures
- ❌ Async function execution errors
- ❌ Fraud detection not working
- ❌ Performance significantly below target
- ❌ Configuration loading failures

## 📞 Support

If you encounter issues with the test suite:

1. Check the troubleshooting section above
2. Review the test output for specific error messages
3. Ensure all dependencies are installed
4. Verify environment configuration
5. Run individual tests to isolate issues

The test suite is designed to be comprehensive and help ensure the framework is working correctly before deployment. 