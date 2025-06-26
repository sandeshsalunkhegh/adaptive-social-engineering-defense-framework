"""
Performance Optimizer for the Adaptive Social Engineering Defense Framework.
Implements optimizations for real-time processing and system performance.
"""

import asyncio
import time
from typing import Dict, List, Any, Optional
from dataclasses import dataclass

from src.utils.logger import get_logger

logger = get_logger(__name__)

@dataclass
class PerformanceMetrics:
    """Performance metrics for monitoring and optimization."""
    processing_time_ms: float
    throughput_per_second: float
    memory_usage_mb: float
    cpu_usage_percent: float
    queue_depth: int
    error_rate: float

class PerformanceOptimizer:
    """
    Performance optimization system for real-time fraud detection.
    """
    
    def __init__(self):
        self.processing_timeout_seconds = 5  # Reduced from 180s
        self.max_concurrent_tasks = 50
        self.batch_size = 100
        self.cache_size = 1000
        
        # Performance monitoring
        self.metrics_history: List[PerformanceMetrics] = []
        self.processing_times: List[float] = []
        
        # Optimization settings
        self.enable_parallel_processing = True
        self.enable_caching = True
        self.enable_batching = True
        
        logger.info("PerformanceOptimizer initialized")

    async def optimize_processing_pipeline(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Optimize the processing pipeline for maximum performance."""
        start_time = time.time()
        
        try:
            # Apply optimizations based on communication type
            comm_type = communication_data.get("comm_type", "unknown")
            
            if comm_type in ["email", "chat"]:
                # Text-based communications - fast path
                result = await self._fast_text_processing(communication_data)
            elif comm_type in ["voice", "video", "image"]:
                # Media communications - optimized path
                result = await self._optimized_media_processing(communication_data)
            else:
                # Default processing
                result = await self._standard_processing(communication_data)
            
            # Record performance metrics
            processing_time = (time.time() - start_time) * 1000
            self._record_metrics(processing_time)
            
            return {
                **result,
                "processing_time_ms": processing_time,
                "optimization_applied": True
            }
            
        except Exception as e:
            logger.error(f"Error in optimized processing: {e}")
            return {
                "error": str(e),
                "processing_time_ms": (time.time() - start_time) * 1000,
                "optimization_applied": False
            }

    async def _fast_text_processing(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Fast processing path for text-based communications."""
        # Parallel processing with reduced timeout
        tasks = [
            self._quick_nlp_analysis(communication_data),
            self._rapid_fraud_check(communication_data),
            self._basic_temporal_check(communication_data)
        ]
        
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Quick result combination
        return self._combine_fast_results(results)

    async def _optimized_media_processing(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Optimized processing for media communications."""
        comm_type = communication_data.get("comm_type", "")
        
        if comm_type == "image":
            return await self._optimized_image_processing(communication_data)
        elif comm_type == "voice":
            return await self._optimized_voice_processing(communication_data)
        elif comm_type == "video":
            return await self._optimized_video_processing(communication_data)
        else:
            return await self._standard_processing(communication_data)

    async def _standard_processing(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Standard processing path with optimizations."""
        # Use semaphore to limit concurrent processing
        semaphore = asyncio.Semaphore(self.max_concurrent_tasks)
        
        async with semaphore:
            tasks = [
                self._analyze_content(communication_data),
                self._analyze_behavior(communication_data),
                self._analyze_patterns(communication_data)
            ]
            
            results = await asyncio.gather(*tasks, return_exceptions=True)
            return self._combine_results(results)

    async def _quick_nlp_analysis(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Quick NLP analysis for text content."""
        text_content = communication_data.get("text_content", "")
        if not text_content:
            return {"sentiment": "neutral", "urgency": 0.0}
        
        # Fast keyword-based analysis
        urgency_keywords = ["urgent", "immediate", "asap", "critical"]
        text_lower = text_content.lower()
        
        urgency_score = sum(1 for keyword in urgency_keywords if keyword in text_lower) / len(urgency_keywords)
        
        return {
            "sentiment": "negative" if urgency_score > 0.5 else "neutral",
            "urgency": urgency_score
        }

    async def _rapid_fraud_check(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Rapid fraud pattern checking."""
        text_content = communication_data.get("text_content", "").lower()
        
        # Quick pattern matching
        fraud_indicators = [
            "account suspended",
            "verify credentials", 
            "wire transfer",
            "urgent action"
        ]
        
        detected_patterns = [
            pattern for pattern in fraud_indicators 
            if pattern in text_content
        ]
        
        return {
            "fraud_score": len(detected_patterns) * 0.3,
            "detected_patterns": detected_patterns
        }

    async def _basic_temporal_check(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Basic temporal anomaly check."""
        # Simplified temporal analysis
        return {
            "temporal_anomaly": 0.0,
            "off_hours": False
        }

    def _combine_fast_results(self, results: List[Any]) -> Dict[str, Any]:
        """Combine results from fast processing."""
        nlp_result = results[0] if not isinstance(results[0], Exception) else {"sentiment": "neutral", "urgency": 0.0}
        fraud_result = results[1] if not isinstance(results[1], Exception) else {"fraud_score": 0.0, "detected_patterns": []}
        temporal_result = results[2] if not isinstance(results[2], Exception) else {"temporal_anomaly": 0.0, "off_hours": False}
        
        # Quick risk calculation
        risk_score = (
            nlp_result.get("urgency", 0.0) * 0.4 +
            fraud_result.get("fraud_score", 0.0) * 0.5 +
            temporal_result.get("temporal_anomaly", 0.0) * 0.1
        )
        
        return {
            "risk_score": min(risk_score, 1.0),
            "risk_level": self._get_risk_level(risk_score),
            "nlp_analysis": nlp_result,
            "fraud_analysis": fraud_result,
            "temporal_analysis": temporal_result
        }

    async def _optimized_image_processing(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Optimized image processing."""
        # Placeholder for optimized image processing
        return {
            "image_analysis": "optimized",
            "deepfake_score": 0.0,
            "processing_optimized": True
        }

    async def _optimized_voice_processing(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Optimized voice processing."""
        # Placeholder for optimized voice processing
        return {
            "voice_analysis": "optimized",
            "deepfake_score": 0.0,
            "processing_optimized": True
        }

    async def _optimized_video_processing(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Optimized video processing."""
        # Placeholder for optimized video processing
        return {
            "video_analysis": "optimized",
            "deepfake_score": 0.0,
            "processing_optimized": True
        }

    async def _analyze_content(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze content with optimizations."""
        # Placeholder for content analysis
        return {"content_analysis": "completed"}

    async def _analyze_behavior(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze behavior with optimizations."""
        # Placeholder for behavior analysis
        return {"behavior_analysis": "completed"}

    async def _analyze_patterns(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze patterns with optimizations."""
        # Placeholder for pattern analysis
        return {"pattern_analysis": "completed"}

    def _combine_results(self, results: List[Any]) -> Dict[str, Any]:
        """Combine results from standard processing."""
        # Placeholder for result combination
        return {
            "combined_analysis": "completed",
            "risk_score": 0.0,
            "risk_level": "SAFE"
        }

    def _get_risk_level(self, risk_score: float) -> str:
        """Get risk level from score."""
        if risk_score >= 0.9:
            return "CRITICAL"
        elif risk_score >= 0.7:
            return "HIGH"
        elif risk_score >= 0.4:
            return "MEDIUM"
        elif risk_score >= 0.1:
            return "LOW"
        else:
            return "SAFE"

    def _record_metrics(self, processing_time_ms: float):
        """Record performance metrics."""
        self.processing_times.append(processing_time_ms)
        
        # Keep only recent metrics
        if len(self.processing_times) > 1000:
            self.processing_times = self.processing_times[-1000:]
        
        # Calculate throughput
        throughput = 1000 / processing_time_ms if processing_time_ms > 0 else 0
        
        metrics = PerformanceMetrics(
            processing_time_ms=processing_time_ms,
            throughput_per_second=throughput,
            memory_usage_mb=0.0,  # Placeholder
            cpu_usage_percent=0.0,  # Placeholder
            queue_depth=0,  # Placeholder
            error_rate=0.0  # Placeholder
        )
        
        self.metrics_history.append(metrics)
        
        # Keep only recent history
        if len(self.metrics_history) > 100:
            self.metrics_history = self.metrics_history[-100:]

    def get_performance_summary(self) -> Dict[str, Any]:
        """Get performance summary."""
        if not self.processing_times:
            return {"message": "No performance data available"}
        
        avg_processing_time = sum(self.processing_times) / len(self.processing_times)
        max_processing_time = max(self.processing_times)
        min_processing_time = min(self.processing_times)
        
        return {
            "average_processing_time_ms": avg_processing_time,
            "max_processing_time_ms": max_processing_time,
            "min_processing_time_ms": min_processing_time,
            "total_communications_processed": len(self.processing_times),
            "throughput_per_second": 1000 / avg_processing_time if avg_processing_time > 0 else 0
        }

    def optimize_settings(self, target_processing_time_ms: float = 1000):
        """Dynamically optimize settings based on performance targets."""
        current_avg = sum(self.processing_times) / len(self.processing_times) if self.processing_times else 0
        
        if current_avg > target_processing_time_ms:
            # Performance is below target, increase optimizations
            self.max_concurrent_tasks = min(self.max_concurrent_tasks + 10, 100)
            self.processing_timeout_seconds = max(self.processing_timeout_seconds - 1, 1)
            logger.info(f"Performance optimization applied: increased concurrency to {self.max_concurrent_tasks}")
        else:
            # Performance is good, maintain current settings
            logger.info("Performance is within target range") 