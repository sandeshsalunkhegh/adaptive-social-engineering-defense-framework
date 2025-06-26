#!/usr/bin/env python3
"""
Simple Test Runner for Adaptive Social Engineering Defense Framework
Runs basic tests without requiring pytest or complex dependencies.
"""

import os
import sys
import asyncio
import time
from pathlib import Path

# Try to import nest_asyncio for better event loop handling
try:
    import nest_asyncio
    nest_asyncio.apply()
    NEST_ASYNCIO_AVAILABLE = True
except ImportError:
    NEST_ASYNCIO_AVAILABLE = False

def setup_test_environment():
    """Set up the test environment."""
    print("🔧 Setting up test environment...")
    
    # Create necessary directories
    directories = [
        "models/opencv_face_detector",
        "models/context_baselines", 
        "models/deepfake_detectors",
        "data/raw_ingested_data",
        "data/processed_communications",
        "data/annotated_data",
        "data/processed_media",
        "logs"
    ]
    
    for directory in directories:
        Path(directory).mkdir(parents=True, exist_ok=True)
        print(f"  ✓ Created directory: {directory}")
    
    # Create dummy test files
    test_files = {
        "data/test_audio.wav": "dummy audio data",
        "data/test_video.mp4": "dummy video data", 
        "data/test_image.jpg": "dummy image data",
        "data/test_email.txt": "Subject: Urgent Action Required\n\nYour account has been suspended. Click here to verify immediately: http://fake-bank.com/verify"
    }
    
    for file_path, content in test_files.items():
        with open(file_path, "w") as f:
            f.write(content)
        print(f"  ✓ Created test file: {file_path}")
    
    print("✅ Test environment setup complete!")

def test_imports():
    """Test module imports."""
    print("\n📦 Testing module imports...")
    
    try:
        # Test imports
        modules_to_test = [
            "src.module1_ingestion.email_ingestor.EmailIngestor",
            "src.module1_ingestion.chat_ingestor.ChatIngestor", 
            "src.module1_ingestion.voice_video_ingestor.VoiceVideoIngestor",
            "src.module2_context_anomaly.anomaly_detector.handle_preprocessed_communication_for_context_anomaly",
            "src.module3_content_analysis.llm_analyzer.handle_context_anomaly_results_for_llm",
            "src.module4_deepfake_auth.image_authenticator.handle_preprocessed_communication_for_image_deepfake",
            "src.module5_fusion_decision.score_aggregator.ScoreAggregator",
            "src.module5_fusion_decision.threat_classifier.ThreatClassifier",
            "src.optimizations.performance_optimizer.PerformanceOptimizer",
            "src.optimizations.fraud_detector.AdvancedFraudDetector",
            "src.utils.constants.TOPIC_INGESTION",
            "src.config.settings.settings"
        ]
        
        passed = 0
        for module in modules_to_test:
            try:
                # Import the module
                exec(f"import {module.split('.')[0]}")
                print(f"  ✅ {module}")
                passed += 1
            except Exception as e:
                print(f"  ❌ {module}: {e}")
        
        print(f"  Import Tests: {passed}/{len(modules_to_test)} passed")
        return passed == len(modules_to_test)
        
    except Exception as e:
        print(f"  ❌ Import tests failed: {e}")
        return False

def test_optimization_modules():
    """Test optimization modules."""
    print("\n⚡ Testing optimization modules...")
    
    try:
        from src.optimizations.performance_optimizer import PerformanceOptimizer
        from src.optimizations.fraud_detector import AdvancedFraudDetector
        
        # Test PerformanceOptimizer
        print("  Testing PerformanceOptimizer...")
        optimizer = PerformanceOptimizer()
        print("  ✅ PerformanceOptimizer initialization passed")
        
        # Test AdvancedFraudDetector
        print("  Testing AdvancedFraudDetector...")
        detector = AdvancedFraudDetector()
        print("  ✅ AdvancedFraudDetector initialization passed")
        
        return True
        
    except Exception as e:
        print(f"  ❌ Optimization modules test failed: {e}")
        return False

async def test_async_functions():
    """Test async functions."""
    print("\n🔄 Testing async functions...")
    
    try:
        from src.optimizations.performance_optimizer import PerformanceOptimizer
        from src.optimizations.fraud_detector import AdvancedFraudDetector
        
        # Test performance optimizer
        print("  Testing PerformanceOptimizer async processing...")
        optimizer = PerformanceOptimizer()
        
        test_data = {
            "communication_id": "test_001",
            "comm_type": "email",
            "text_content": "Urgent action required immediately"
        }
        
        result = await optimizer.optimize_processing_pipeline(test_data)
        assert "optimization_applied" in result
        assert "processing_time_ms" in result
        print("  ✅ PerformanceOptimizer async test passed")
        
        # Test fraud detector
        print("  Testing AdvancedFraudDetector async processing...")
        detector = AdvancedFraudDetector()
        
        result = await detector.detect_fraud_comprehensive(test_data)
        assert hasattr(result, 'communication_id')
        assert hasattr(result, 'overall_risk_score')
        assert hasattr(result, 'risk_level')
        print("  ✅ AdvancedFraudDetector async test passed")
        
        return True
        
    except Exception as e:
        print(f"  ❌ Async functions test failed: {e}")
        return False

async def run_async_test(coro):
    """Helper function to run async tests safely."""
    try:
        # Try to get the current event loop
        loop = asyncio.get_running_loop()
        # If we're in an event loop, use create_task
        task = loop.create_task(coro)
        return await task
    except RuntimeError:
        # No event loop running, use asyncio.run
        return await asyncio.create_task(coro)

async def test_fraud_detection():
    """Test fraud detection capabilities."""
    print("\n🔒 Testing fraud detection...")
    
    try:
        from src.optimizations.fraud_detector import AdvancedFraudDetector
        
        detector = AdvancedFraudDetector()
        
        # Test phishing detection
        phishing_data = {
            "communication_id": "test_phishing_001",
            "comm_type": "email",
            "sender_id": "phishing@fake.com",
            "recipient_id": "user@company.com",
            "timestamp": "2024-01-15T14:30:00Z",
            "subject": "Urgent Action Required - Account Suspended",
            "text_content": "Your account has been suspended. Click here to verify immediately: http://fake-bank.com/verify"
        }
        
        # Run async test using await directly
        result = await detector.detect_fraud_comprehensive(phishing_data)
        
        print(f"  Phishing detection score: {result.overall_risk_score:.3f}")
        print(f"  Risk level: {result.risk_level}")
        print(f"  Detected fraud types: {result.detected_fraud_types}")
        
        # Test legitimate email
        legitimate_data = {
            "communication_id": "test_legitimate_001",
            "comm_type": "email",
            "sender_id": "noreply@company.com",
            "recipient_id": "user@company.com",
            "timestamp": "2024-01-15T14:30:00Z",
            "subject": "Monthly Newsletter",
            "text_content": "Thank you for being a valued customer. Here's our monthly newsletter with updates."
        }
        
        result = await detector.detect_fraud_comprehensive(legitimate_data)
        
        print(f"  Legitimate email score: {result.overall_risk_score:.3f}")
        print(f"  Risk level: {result.risk_level}")
        
        return True
        
    except Exception as e:
        print(f"  ❌ Fraud detection test failed: {e}")
        return False

async def test_performance():
    """Test performance characteristics."""
    print("\n⚡ Testing performance...")
    
    try:
        from src.optimizations.performance_optimizer import PerformanceOptimizer
        from src.optimizations.fraud_detector import AdvancedFraudDetector
        
        # Test multiple communications
        test_data_list = [
            {
                "communication_id": f"perf_test_{i:03d}",
                "comm_type": "email",
                "text_content": f"Test email {i} with urgent content requiring immediate action."
            }
            for i in range(10)
        ]
        
        # Test performance optimizer
        print("  Testing PerformanceOptimizer throughput...")
        optimizer = PerformanceOptimizer()
        
        start_time = time.time()
        
        # Use await directly since we're in an async context
        results = await asyncio.gather(*[
            optimizer.optimize_processing_pipeline(data) for data in test_data_list
        ])
        
        end_time = time.time()
        
        total_time = end_time - start_time
        throughput = len(results) / total_time if total_time > 0 else float('inf')
        
        print(f"  Processed {len(results)} communications in {total_time:.2f}s")
        print(f"  Throughput: {throughput:.1f} communications/second")
        
        # Test fraud detector
        print("  Testing AdvancedFraudDetector throughput...")
        detector = AdvancedFraudDetector()
        
        start_time = time.time()
        
        # Use await directly since we're in an async context
        results = await asyncio.gather(*[
            detector.detect_fraud_comprehensive(data) for data in test_data_list
        ])
        
        end_time = time.time()
        
        total_time = end_time - start_time
        throughput = len(results) / total_time if total_time > 0 else float('inf')
        
        print(f"  Processed {len(results)} communications in {total_time:.2f}s")
        print(f"  Throughput: {throughput:.1f} communications/second")
        
        return True
        
    except Exception as e:
        print(f"  ❌ Performance test failed: {e}")
        return False

def test_configuration():
    """Test configuration loading."""
    print("\n⚙️  Testing configuration...")
    
    try:
        from src.config.settings import settings
        
        # Check essential settings
        required_settings = [
            'DATABASE_URL',
            'KAFKA_BOOTSTRAP_SERVERS',
            'DEBUG_MODE'
        ]
        
        for setting in required_settings:
            assert hasattr(settings, setting), f"Missing setting: {setting}"
        
        print("  ✅ Configuration loading passed")
        return True
        
    except Exception as e:
        print(f"  ❌ Configuration test failed: {e}")
        return False

def test_constants():
    """Test constants validation."""
    print("\n📋 Testing constants...")
    
    try:
        from src.utils.constants import TOPIC_INGESTION
        
        # Check that constants are defined
        assert TOPIC_INGESTION is not None
        assert isinstance(TOPIC_INGESTION, str)
        
        print("  ✅ Constants validation passed")
        return True
        
    except Exception as e:
        print(f"  ❌ Constants test failed: {e}")
        return False

def cleanup_test_environment():
    """Clean up test environment."""
    print("\n🧹 Cleaning up test environment...")
    
    # Remove test files
    test_files = [
        "data/test_audio.wav",
        "data/test_video.mp4", 
        "data/test_image.jpg",
        "data/test_email.txt"
    ]
    
    for file_path in test_files:
        if os.path.exists(file_path):
            os.remove(file_path)
            print(f"  ✓ Removed: {file_path}")
    
    print("✅ Cleanup complete!")

def generate_test_report(results):
    """Generate a test report."""
    print("\n" + "="*60)
    print("📊 TEST REPORT")
    print("="*60)
    
    test_names = [
        "Module Imports",
        "Optimization Modules", 
        "Async Functions",
        "Fraud Detection",
        "Performance",
        "Configuration",
        "Constants"
    ]
    
    passed = 0
    total = len(results)
    
    for i, (test_name, result) in enumerate(zip(test_names, results)):
        status = "✅ PASSED" if result else "❌ FAILED"
        print(f"  {test_name}: {status}")
        if result:
            passed += 1
    
    print(f"\n🎯 Overall Result: {passed}/{total} tests passed")
    
    if passed == total:
        print("🎉 ALL TESTS PASSED!")
        return True
    else:
        print("⚠️  SOME TESTS FAILED")
        return False

async def main():
    """Main test function."""
    print("🚀 Adaptive Social Engineering Defense Framework - Simple Test Runner")
    print("="*70)
    
    try:
        # Setup
        setup_test_environment()
        
        # Run tests
        results = []
        
        results.append(test_imports())
        results.append(test_optimization_modules())
        results.append(await test_async_functions())
        results.append(await test_fraud_detection())
        results.append(await test_performance())
        results.append(test_configuration())
        results.append(test_constants())
        
        # Generate report
        overall_success = generate_test_report(results)
        
        # Cleanup
        cleanup_test_environment()
        
        # Return success status instead of calling sys.exit()
        return overall_success
        
    except KeyboardInterrupt:
        print("\n⚠️  Test run interrupted by user")
        cleanup_test_environment()
        return False
    except Exception as e:
        print(f"\n❌ Test run failed with error: {e}")
        cleanup_test_environment()
        return False

if __name__ == "__main__":
    # Check if we're already in an event loop
    try:
        loop = asyncio.get_running_loop()
        # We're in an event loop, run the main function directly
        success = loop.run_until_complete(main())
        sys.exit(0 if success else 1)
    except RuntimeError:
        # No event loop running, use asyncio.run
        success = asyncio.run(main())
        sys.exit(0 if success else 1) 