"""
Advanced Fraud Detector for the Adaptive Social Engineering Defense Framework.
Implements optimized fraud detection with AI integration.
"""

import asyncio
import time
from typing import Dict, List, Any
from dataclasses import dataclass

from src.utils.logger import get_logger
from src.utils.constants import *

logger = get_logger(__name__)

@dataclass
class FraudDetectionResult:
    """Structured result for fraud detection analysis."""
    communication_id: str
    overall_risk_score: float
    risk_level: str
    detected_fraud_types: List[str]
    confidence_scores: Dict[str, float]
    processing_time_ms: float
    explanation: str

class AdvancedFraudDetector:
    """
    Advanced fraud detection system with optimized processing.
    """
    
    def __init__(self):
        self.processing_timeout_seconds = 5  # Reduced from 180s to 5s
        self.parallel_semaphore = asyncio.Semaphore(50)
        
        # Fraud pattern databases
        self.fraud_patterns = self._load_fraud_patterns()
        
        logger.info("AdvancedFraudDetector initialized")

    def _load_fraud_patterns(self) -> Dict[str, List[Dict]]:
        """Load fraud detection patterns."""
        return {
            "phishing": [
                {"pattern": "urgent.*action.*required", "weight": 0.8},
                {"pattern": "account.*suspended", "weight": 0.9},
                {"pattern": "verify.*credentials", "weight": 0.7},
                {"pattern": "click.*here.*secure", "weight": 0.8}
            ],
            "business_email_compromise": [
                {"pattern": "wire.*transfer.*urgent", "weight": 0.9},
                {"pattern": "executive.*request.*confidential", "weight": 0.8},
                {"pattern": "invoice.*payment.*immediate", "weight": 0.7}
            ],
            "voice_phishing": [
                {"pattern": "call.*back.*immediately", "weight": 0.7},
                {"pattern": "press.*1.*verify", "weight": 0.8},
                {"pattern": "social.*security.*number", "weight": 0.9}
            ]
        }

    async def detect_fraud_comprehensive(self, communication_data: Dict[str, Any]) -> FraudDetectionResult:
        """Comprehensive fraud detection with parallel processing."""
        start_time = time.time()
        comm_id = communication_data.get("communication_id", "unknown")
        
        logger.info(f"Starting comprehensive fraud detection for {comm_id}")
        
        try:
            # Parallel processing of analysis types
            async with self.parallel_semaphore:
                tasks = [
                    self._analyze_nlp_content(communication_data),
                    self._analyze_fraud_patterns(communication_data),
                    self._analyze_temporal_anomalies(communication_data)
                ]
                
                results = await asyncio.gather(*tasks, return_exceptions=True)
                
                # Handle exceptions in results
                nlp_result = results[0] if not isinstance(results[0], Exception) else {"sentiment_score": 0.0, "urgency_score": 0.0}
                fraud_result = results[1] if not isinstance(results[1], Exception) else {}
                temporal_result = results[2] if not isinstance(results[2], Exception) else {}
                
                # Combine results
                combined_result = self._combine_analysis_results(
                    nlp_result, fraud_result, temporal_result
                )
                
                explanation = self._generate_explanation(combined_result)
                processing_time = (time.time() - start_time) * 1000
                
                return FraudDetectionResult(
                    communication_id=comm_id,
                    overall_risk_score=combined_result["overall_risk_score"],
                    risk_level=combined_result["risk_level"],
                    detected_fraud_types=combined_result["detected_fraud_types"],
                    confidence_scores=combined_result["confidence_scores"],
                    processing_time_ms=processing_time,
                    explanation=explanation
                )
                
        except Exception as e:
            logger.error(f"Error in fraud detection for {comm_id}: {e}")
            return FraudDetectionResult(
                communication_id=comm_id,
                overall_risk_score=0.0,
                risk_level="UNKNOWN",
                detected_fraud_types=[],
                confidence_scores={},
                processing_time_ms=(time.time() - start_time) * 1000,
                explanation=f"Error: {str(e)}"
            )

    async def _analyze_nlp_content(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze text content using NLP techniques."""
        text_content = communication_data.get("text_content", "")
        if not text_content:
            return {"sentiment_score": 0.0, "urgency_score": 0.0}
        
        # Simple sentiment analysis
        negative_words = ["urgent", "suspended", "verify", "immediate", "critical"]
        text_lower = text_content.lower()
        negative_count = sum(1 for word in negative_words if word in text_lower)
        
        sentiment_score = min(negative_count * 0.2, 1.0)
        urgency_score = min(negative_count * 0.3, 1.0)
        
        return {
            "sentiment_score": sentiment_score,
            "urgency_score": urgency_score,
            "negative_word_count": negative_count
        }

    async def _analyze_fraud_patterns(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze for specific fraud patterns."""
        text_content = communication_data.get("text_content", "").lower()
        detected_patterns = {}
        
        for fraud_type, patterns in self.fraud_patterns.items():
            score = 0.0
            matched_patterns = []
            
            for pattern_info in patterns:
                pattern = pattern_info["pattern"]
                weight = pattern_info["weight"]
                
                if pattern in text_content:
                    score += weight
                    matched_patterns.append(pattern)
            
            if score > 0.5:
                detected_patterns[fraud_type] = {
                    "score": min(score, 1.0),
                    "matched_patterns": matched_patterns
                }
        
        return detected_patterns

    async def _analyze_temporal_anomalies(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze temporal patterns for anomalies."""
        timestamp = communication_data.get("timestamp")
        if not timestamp:
            return {}
        
        # Simplified temporal analysis
        temporal_anomalies = {}
        
        # Check if timestamp indicates off-hours (simplified)
        if "timestamp" in str(timestamp):
            temporal_anomalies["off_hours"] = 0.3
        
        return temporal_anomalies

    def _combine_analysis_results(self, nlp_result: Dict[str, Any], fraud_result: Dict[str, Any], 
                                 temporal_result: Dict[str, Any]) -> Dict[str, Any]:
        """Combine all analysis results."""
        weights = {"nlp": 0.4, "fraud_patterns": 0.5, "temporal": 0.1}
        
        nlp_score = self._calculate_nlp_score(nlp_result)
        fraud_score = self._calculate_fraud_score(fraud_result)
        temporal_score = self._calculate_temporal_score(temporal_result)
        
        overall_risk_score = (
            nlp_score * weights["nlp"] +
            fraud_score * weights["fraud_patterns"] +
            temporal_score * weights["temporal"]
        )
        
        risk_level = self._determine_risk_level(overall_risk_score)
        detected_fraud_types = list(fraud_result.keys())
        
        return {
            "overall_risk_score": overall_risk_score,
            "risk_level": risk_level,
            "detected_fraud_types": detected_fraud_types,
            "confidence_scores": {
                "nlp": nlp_score,
                "fraud_patterns": fraud_score,
                "temporal": temporal_score
            }
        }

    def _generate_explanation(self, combined_result: Dict[str, Any]) -> str:
        """Generate explanation of results."""
        parts = []
        parts.append(f"Risk: {combined_result['risk_level']} ({combined_result['overall_risk_score']:.3f})")
        
        fraud_types = combined_result["detected_fraud_types"]
        if fraud_types:
            parts.append(f"Detected: {', '.join(fraud_types)}")
        
        return " | ".join(parts)

    def _calculate_nlp_score(self, nlp_result: Dict) -> float:
        """Calculate NLP-based risk score."""
        sentiment_score = nlp_result.get("sentiment_score", 0.0)
        urgency_score = nlp_result.get("urgency_score", 0.0)
        return max(sentiment_score, urgency_score)

    def _calculate_fraud_score(self, fraud_result: Dict) -> float:
        """Calculate fraud pattern score."""
        if not fraud_result:
            return 0.0
        return max(pattern_info["score"] for pattern_info in fraud_result.values())

    def _calculate_temporal_score(self, temporal_result: Dict) -> float:
        """Calculate temporal anomaly score."""
        if not temporal_result:
            return 0.0
        return max(temporal_result.values())

    def _determine_risk_level(self, risk_score: float) -> str:
        """Determine risk level."""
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