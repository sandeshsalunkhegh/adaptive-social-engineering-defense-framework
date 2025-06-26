"""
Advanced Fraud Detector Module
Implements optimized fraud detection with AI integration for the Adaptive Social Engineering Defense Framework.
"""

import asyncio
import json
import time
from typing import Dict, List, Optional, Tuple, Any
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor
import numpy as np

# AI/ML imports
try:
    from transformers import pipeline, AutoModelForSequenceClassification, AutoTokenizer
    from torch import nn, optim
    import torch
    TORCH_AVAILABLE = True
except ImportError:
    TORCH_AVAILABLE = False
    print("Warning: PyTorch not available. Using fallback implementations.")

# Computer vision imports
try:
    import cv2
    import librosa
    CV_AVAILABLE = True
except ImportError:
    CV_AVAILABLE = False
    print("Warning: OpenCV/librosa not available. Using fallback implementations.")

from src.utils.logger import get_logger
from src.utils.constants import *
from src.utils.exceptions import *

logger = get_logger(__name__)

@dataclass
class FraudDetectionResult:
    """Structured result for fraud detection analysis."""
    communication_id: str
    overall_risk_score: float
    risk_level: str
    detected_fraud_types: List[str]
    confidence_scores: Dict[str, float]
    behavioral_anomalies: Dict[str, float]
    deepfake_indicators: Dict[str, float]
    nlp_analysis: Dict[str, Any]
    processing_time_ms: float
    explanation: str

class AdvancedFraudDetector:
    """
    Advanced fraud detection system with AI integration.
    Implements real-time processing, parallel analysis, and specialized fraud detection.
    """
    
    def __init__(self):
        self.processing_timeout_seconds = 5  # Reduced from 180s to 5s
        self.parallel_semaphore = asyncio.Semaphore(50)  # Limit concurrent processing
        self.thread_pool = ThreadPoolExecutor(max_workers=20)
        
        # Initialize AI models
        self._initialize_ai_models()
        
        # Fraud pattern databases
        self.fraud_patterns = self._load_fraud_patterns()
        self.behavioral_baselines = self._load_behavioral_baselines()
        
        logger.info("AdvancedFraudDetector initialized with AI models and fraud patterns")

    def _initialize_ai_models(self):
        """Initialize AI models for fraud detection."""
        self.ai_models = {}
        
        if TORCH_AVAILABLE:
            try:
                # NLP Models
                self.ai_models['sentiment'] = pipeline(
                    "sentiment-analysis", 
                    model="cardiffnlp/twitter-roberta-base-sentiment-latest"
                )
                
                self.ai_models['ner'] = pipeline(
                    "ner", 
                    model="dbmdz/bert-large-cased-finetuned-conll03-english"
                )
                
                self.ai_models['text_classification'] = pipeline(
                    "text-classification",
                    model="microsoft/DialoGPT-medium"
                )
                
                logger.info("AI models loaded successfully")
                
            except Exception as e:
                logger.error(f"Failed to load AI models: {e}")
                self.ai_models = {}
        else:
            logger.warning("PyTorch not available. Using fallback implementations.")

    def _load_fraud_patterns(self) -> Dict[str, List[Dict]]:
        """Load fraud detection patterns from configuration."""
        return {
            "phishing": [
                {"pattern": r"urgent.*action.*required", "weight": 0.8},
                {"pattern": r"account.*suspended", "weight": 0.9},
                {"pattern": r"verify.*credentials", "weight": 0.7},
                {"pattern": r"click.*here.*secure", "weight": 0.8},
                {"pattern": r"limited.*time.*offer", "weight": 0.6}
            ],
            "business_email_compromise": [
                {"pattern": r"wire.*transfer.*urgent", "weight": 0.9},
                {"pattern": r"executive.*request.*confidential", "weight": 0.8},
                {"pattern": r"invoice.*payment.*immediate", "weight": 0.7},
                {"pattern": r"bank.*account.*change", "weight": 0.9}
            ],
            "voice_phishing": [
                {"pattern": r"call.*back.*immediately", "weight": 0.7},
                {"pattern": r"press.*1.*verify", "weight": 0.8},
                {"pattern": r"social.*security.*number", "weight": 0.9},
                {"pattern": r"credit.*card.*expired", "weight": 0.8}
            ],
            "deepfake_impersonation": [
                {"pattern": r"ceo.*voice.*message", "weight": 0.8},
                {"pattern": r"executive.*video.*call", "weight": 0.9},
                {"pattern": r"urgent.*personal.*request", "weight": 0.7}
            ]
        }

    def _load_behavioral_baselines(self) -> Dict[str, Dict]:
        """Load behavioral baseline patterns."""
        return {
            "typing_patterns": {
                "normal_typing_speed": 200,  # ms between keystrokes
                "normal_error_rate": 0.05,   # 5% error rate
                "normal_pause_patterns": [100, 500, 1000]  # ms
            },
            "communication_patterns": {
                "normal_response_time": 300,  # seconds
                "normal_message_length": 150,  # characters
                "normal_sentiment_variance": 0.3
            },
            "temporal_patterns": {
                "normal_hours": [8, 18],  # 8 AM to 6 PM
                "normal_days": [0, 4],    # Monday to Friday
                "normal_frequency": 5     # messages per day
            }
        }

    async def detect_fraud_comprehensive(self, communication_data: Dict[str, Any]) -> FraudDetectionResult:
        """
        Comprehensive fraud detection with parallel processing.
        """
        start_time = time.time()
        comm_id = communication_data.get("communication_id", "unknown")
        
        logger.info(f"Starting comprehensive fraud detection for {comm_id}")
        
        try:
            # Parallel processing of all analysis types
            async with self.parallel_semaphore:
                tasks = [
                    self._analyze_nlp_content(communication_data),
                    self._analyze_behavioral_patterns(communication_data),
                    self._analyze_deepfake_indicators(communication_data),
                    self._analyze_fraud_patterns(communication_data),
                    self._analyze_temporal_anomalies(communication_data)
                ]
                
                results = await asyncio.gather(*tasks, return_exceptions=True)
                
                # Process results and handle exceptions
                nlp_result, behavioral_result, deepfake_result, fraud_result, temporal_result = results
                
                # Combine all analysis results
                combined_result = self._combine_analysis_results(
                    nlp_result, behavioral_result, deepfake_result, fraud_result, temporal_result
                )
                
                # Generate explanation
                explanation = self._generate_explanation(combined_result)
                
                processing_time = (time.time() - start_time) * 1000  # Convert to milliseconds
                
                return FraudDetectionResult(
                    communication_id=comm_id,
                    overall_risk_score=combined_result["overall_risk_score"],
                    risk_level=combined_result["risk_level"],
                    detected_fraud_types=combined_result["detected_fraud_types"],
                    confidence_scores=combined_result["confidence_scores"],
                    behavioral_anomalies=combined_result["behavioral_anomalies"],
                    deepfake_indicators=combined_result["deepfake_indicators"],
                    nlp_analysis=combined_result["nlp_analysis"],
                    processing_time_ms=processing_time,
                    explanation=explanation
                )
                
        except Exception as e:
            logger.error(f"Error in comprehensive fraud detection for {comm_id}: {e}", exc_info=True)
            # Return safe default result
            return FraudDetectionResult(
                communication_id=comm_id,
                overall_risk_score=0.0,
                risk_level="UNKNOWN",
                detected_fraud_types=[],
                confidence_scores={},
                behavioral_anomalies={},
                deepfake_indicators={},
                nlp_analysis={},
                processing_time_ms=(time.time() - start_time) * 1000,
                explanation=f"Error during analysis: {str(e)}"
            )

    async def _analyze_nlp_content(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze text content using NLP models."""
        text_content = communication_data.get("text_content", "")
        if not text_content:
            return {"sentiment_score": 0.0, "entities": [], "intent_score": 0.0}
        
        try:
            # Run NLP analysis in thread pool to avoid blocking
            loop = asyncio.get_running_loop()
            
            # Sentiment analysis
            sentiment_result = await loop.run_in_executor(
                self.thread_pool,
                self.ai_models.get('sentiment', self._fallback_sentiment_analysis),
                text_content
            )
            
            # Named entity recognition
            ner_result = await loop.run_in_executor(
                self.thread_pool,
                self.ai_models.get('ner', self._fallback_ner_analysis),
                text_content
            )
            
            # Intent classification
            intent_result = await loop.run_in_executor(
                self.thread_pool,
                self._analyze_intent,
                text_content
            )
            
            return {
                "sentiment_score": self._extract_sentiment_score(sentiment_result),
                "entities": self._extract_entities(ner_result),
                "intent_score": intent_result["score"],
                "intent_type": intent_result["type"],
                "urgency_indicators": self._detect_urgency_indicators(text_content)
            }
            
        except Exception as e:
            logger.error(f"Error in NLP analysis: {e}")
            return {"sentiment_score": 0.0, "entities": [], "intent_score": 0.0}

    async def _analyze_behavioral_patterns(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze behavioral patterns for anomalies."""
        try:
            behavioral_anomalies = {}
            
            # Analyze typing patterns if available
            if "typing_data" in communication_data:
                typing_anomaly = await self._analyze_typing_patterns(
                    communication_data["typing_data"]
                )
                behavioral_anomalies["typing_anomaly"] = typing_anomaly
            
            # Analyze communication patterns
            comm_anomaly = await self._analyze_communication_patterns(communication_data)
            behavioral_anomalies["communication_anomaly"] = comm_anomaly
            
            # Analyze user behavior
            user_anomaly = await self._analyze_user_behavior(communication_data)
            behavioral_anomalies["user_anomaly"] = user_anomaly
            
            return behavioral_anomalies
            
        except Exception as e:
            logger.error(f"Error in behavioral analysis: {e}")
            return {}

    async def _analyze_deepfake_indicators(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze deepfake indicators in media content."""
        try:
            deepfake_indicators = {}
            
            # Image deepfake analysis
            if "image_data" in communication_data:
                image_score = await self._analyze_image_deepfake(
                    communication_data["image_data"]
                )
                deepfake_indicators["image_deepfake_score"] = image_score
            
            # Voice deepfake analysis
            if "voice_data" in communication_data:
                voice_score = await self._analyze_voice_deepfake(
                    communication_data["voice_data"]
                )
                deepfake_indicators["voice_deepfake_score"] = voice_score
            
            # Video deepfake analysis
            if "video_data" in communication_data:
                video_score = await self._analyze_video_deepfake(
                    communication_data["video_data"]
                )
                deepfake_indicators["video_deepfake_score"] = video_score
            
            return deepfake_indicators
            
        except Exception as e:
            logger.error(f"Error in deepfake analysis: {e}")
            return {}

    async def _analyze_fraud_patterns(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze communication for specific fraud patterns."""
        try:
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
                
                if score > 0.5:  # Threshold for detection
                    detected_patterns[fraud_type] = {
                        "score": min(score, 1.0),
                        "matched_patterns": matched_patterns,
                        "confidence": self._calculate_pattern_confidence(score, len(matched_patterns))
                    }
            
            return detected_patterns
            
        except Exception as e:
            logger.error(f"Error in fraud pattern analysis: {e}")
            return {}

    async def _analyze_temporal_anomalies(self, communication_data: Dict[str, Any]) -> Dict[str, Any]:
        """Analyze temporal patterns for anomalies."""
        try:
            timestamp = communication_data.get("timestamp")
            if not timestamp:
                return {}
            
            # Convert timestamp to datetime if needed
            if isinstance(timestamp, str):
                from datetime import datetime
                timestamp = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
            
            temporal_anomalies = {}
            
            # Check time of day
            hour = timestamp.hour
            if hour < 6 or hour > 22:  # Outside normal hours
                temporal_anomalies["off_hours"] = 0.8
            
            # Check day of week
            weekday = timestamp.weekday()
            if weekday >= 5:  # Weekend
                temporal_anomalies["weekend_activity"] = 0.6
            
            # Check frequency (would need historical data)
            # This is a simplified implementation
            
            return temporal_anomalies
            
        except Exception as e:
            logger.error(f"Error in temporal analysis: {e}")
            return {}

    def _combine_analysis_results(self, nlp_result: Dict, behavioral_result: Dict, 
                                 deepfake_result: Dict, fraud_result: Dict, 
                                 temporal_result: Dict) -> Dict[str, Any]:
        """Combine all analysis results into final risk assessment."""
        
        # Weighted scoring system
        weights = {
            "nlp": 0.25,
            "behavioral": 0.20,
            "deepfake": 0.30,
            "fraud_patterns": 0.20,
            "temporal": 0.05
        }
        
        # Calculate component scores
        nlp_score = self._calculate_nlp_score(nlp_result)
        behavioral_score = self._calculate_behavioral_score(behavioral_result)
        deepfake_score = self._calculate_deepfake_score(deepfake_result)
        fraud_score = self._calculate_fraud_score(fraud_result)
        temporal_score = self._calculate_temporal_score(temporal_result)
        
        # Weighted combination
        overall_risk_score = (
            nlp_score * weights["nlp"] +
            behavioral_score * weights["behavioral"] +
            deepfake_score * weights["deepfake"] +
            fraud_score * weights["fraud_patterns"] +
            temporal_score * weights["temporal"]
        )
        
        # Determine risk level
        risk_level = self._determine_risk_level(overall_risk_score)
        
        # Collect detected fraud types
        detected_fraud_types = list(fraud_result.keys())
        
        return {
            "overall_risk_score": overall_risk_score,
            "risk_level": risk_level,
            "detected_fraud_types": detected_fraud_types,
            "confidence_scores": {
                "nlp": nlp_score,
                "behavioral": behavioral_score,
                "deepfake": deepfake_score,
                "fraud_patterns": fraud_score,
                "temporal": temporal_score
            },
            "behavioral_anomalies": behavioral_result,
            "deepfake_indicators": deepfake_result,
            "nlp_analysis": nlp_result
        }

    def _generate_explanation(self, combined_result: Dict[str, Any]) -> str:
        """Generate human-readable explanation of fraud detection results."""
        explanation_parts = []
        
        risk_level = combined_result["risk_level"]
        overall_score = combined_result["overall_risk_score"]
        
        explanation_parts.append(f"Risk Level: {risk_level} (Score: {overall_score:.3f})")
        
        # Explain detected fraud types
        fraud_types = combined_result["detected_fraud_types"]
        if fraud_types:
            explanation_parts.append(f"Detected fraud types: {', '.join(fraud_types)}")
        
        # Explain high-scoring components
        confidence_scores = combined_result["confidence_scores"]
        for component, score in confidence_scores.items():
            if score > 0.5:
                explanation_parts.append(f"High {component} score: {score:.3f}")
        
        # Explain behavioral anomalies
        behavioral_anomalies = combined_result["behavioral_anomalies"]
        for anomaly, score in behavioral_anomalies.items():
            if score > 0.5:
                explanation_parts.append(f"Behavioral anomaly: {anomaly} (score: {score:.3f})")
        
        # Explain deepfake indicators
        deepfake_indicators = combined_result["deepfake_indicators"]
        for indicator, score in deepfake_indicators.items():
            if score > 0.5:
                explanation_parts.append(f"Deepfake indicator: {indicator} (score: {score:.3f})")
        
        return " | ".join(explanation_parts)

    # Helper methods for score calculations
    def _calculate_nlp_score(self, nlp_result: Dict) -> float:
        """Calculate NLP-based risk score."""
        score = 0.0
        
        # Sentiment analysis
        sentiment_score = nlp_result.get("sentiment_score", 0.0)
        if sentiment_score > 0.8:  # Very negative sentiment
            score += 0.3
        
        # Intent analysis
        intent_score = nlp_result.get("intent_score", 0.0)
        score += intent_score * 0.4
        
        # Urgency indicators
        urgency_indicators = nlp_result.get("urgency_indicators", [])
        score += len(urgency_indicators) * 0.1
        
        return min(score, 1.0)

    def _calculate_behavioral_score(self, behavioral_result: Dict) -> float:
        """Calculate behavioral anomaly score."""
        if not behavioral_result:
            return 0.0
        
        total_score = sum(behavioral_result.values())
        return min(total_score / len(behavioral_result), 1.0)

    def _calculate_deepfake_score(self, deepfake_result: Dict) -> float:
        """Calculate deepfake detection score."""
        if not deepfake_result:
            return 0.0
        
        scores = list(deepfake_result.values())
        return max(scores) if scores else 0.0

    def _calculate_fraud_score(self, fraud_result: Dict) -> float:
        """Calculate fraud pattern score."""
        if not fraud_result:
            return 0.0
        
        max_score = max(
            pattern_info["score"] 
            for pattern_info in fraud_result.values()
        )
        return max_score

    def _calculate_temporal_score(self, temporal_result: Dict) -> float:
        """Calculate temporal anomaly score."""
        if not temporal_result:
            return 0.0
        
        return max(temporal_result.values())

    def _determine_risk_level(self, risk_score: float) -> str:
        """Determine risk level based on score."""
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

    # Fallback methods for when AI models are not available
    def _fallback_sentiment_analysis(self, text: str) -> Dict[str, Any]:
        """Fallback sentiment analysis when AI models are not available."""
        # Simple keyword-based sentiment analysis
        negative_words = ["urgent", "suspended", "verify", "immediate", "critical"]
        positive_words = ["thank", "good", "great", "excellent", "welcome"]
        
        text_lower = text.lower()
        negative_count = sum(1 for word in negative_words if word in text_lower)
        positive_count = sum(1 for word in positive_words if word in text_lower)
        
        if negative_count > positive_count:
            return {"label": "NEGATIVE", "score": 0.8}
        elif positive_count > negative_count:
            return {"label": "POSITIVE", "score": 0.7}
        else:
            return {"label": "NEUTRAL", "score": 0.5}

    def _fallback_ner_analysis(self, text: str) -> List[Dict[str, Any]]:
        """Fallback NER analysis when AI models are not available."""
        # Simple entity extraction based on patterns
        entities = []
        
        # Email patterns
        import re
        email_pattern = r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b'
        emails = re.findall(email_pattern, text)
        for email in emails:
            entities.append({"entity": email, "score": 0.9, "type": "EMAIL"})
        
        # URL patterns
        url_pattern = r'http[s]?://(?:[a-zA-Z]|[0-9]|[$-_@.&+]|[!*\\(\\),]|(?:%[0-9a-fA-F][0-9a-fA-F]))+'
        urls = re.findall(url_pattern, text)
        for url in urls:
            entities.append({"entity": url, "score": 0.8, "type": "URL"})
        
        return entities

    def _analyze_intent(self, text: str) -> Dict[str, Any]:
        """Analyze intent from text content."""
        text_lower = text.lower()
        
        # Intent classification based on keywords
        intents = {
            "phishing": ["verify", "account", "suspended", "urgent", "click"],
            "business_email_compromise": ["wire", "transfer", "executive", "invoice", "payment"],
            "voice_phishing": ["call", "press", "social", "security", "credit"],
            "legitimate": ["thank", "welcome", "information", "update", "newsletter"]
        }
        
        max_score = 0.0
        detected_intent = "unknown"
        
        for intent, keywords in intents.items():
            score = sum(1 for keyword in keywords if keyword in text_lower) / len(keywords)
            if score > max_score:
                max_score = score
                detected_intent = intent
        
        return {"type": detected_intent, "score": max_score}

    def _detect_urgency_indicators(self, text: str) -> List[str]:
        """Detect urgency indicators in text."""
        urgency_keywords = [
            "urgent", "immediate", "asap", "now", "quickly", "hurry",
            "limited time", "expires", "deadline", "critical", "emergency"
        ]
        
        text_lower = text.lower()
        detected_indicators = [
            keyword for keyword in urgency_keywords 
            if keyword in text_lower
        ]
        
        return detected_indicators

    # Placeholder methods for behavioral analysis
    async def _analyze_typing_patterns(self, typing_data: Dict) -> float:
        """Analyze typing patterns for anomalies."""
        # Placeholder implementation
        return 0.0

    async def _analyze_communication_patterns(self, communication_data: Dict) -> float:
        """Analyze communication patterns for anomalies."""
        # Placeholder implementation
        return 0.0

    async def _analyze_user_behavior(self, communication_data: Dict) -> float:
        """Analyze user behavior for anomalies."""
        # Placeholder implementation
        return 0.0

    # Placeholder methods for deepfake analysis
    async def _analyze_image_deepfake(self, image_data: bytes) -> float:
        """Analyze image for deepfake indicators."""
        # Placeholder implementation
        return 0.0

    async def _analyze_voice_deepfake(self, voice_data: bytes) -> float:
        """Analyze voice for deepfake indicators."""
        # Placeholder implementation
        return 0.0

    async def _analyze_video_deepfake(self, video_data: bytes) -> float:
        """Analyze video for deepfake indicators."""
        # Placeholder implementation
        return 0.0

    def _calculate_pattern_confidence(self, score: float, pattern_count: int) -> float:
        """Calculate confidence based on pattern score and count."""
        base_confidence = score
        pattern_bonus = min(pattern_count * 0.1, 0.3)  # Up to 30% bonus for multiple patterns
        return min(base_confidence + pattern_bonus, 1.0)

    def _extract_sentiment_score(self, sentiment_result: Dict[str, Any]) -> float:
        """Extract sentiment score from analysis result."""
        if isinstance(sentiment_result, dict):
            return sentiment_result.get("score", 0.0)
        return 0.0

    def _extract_entities(self, ner_result: List[Dict[str, Any]]) -> List[str]:
        """Extract entities from NER analysis result."""
        if isinstance(ner_result, list):
            return [entity.get("entity", "") for entity in ner_result]
        return []

# Example usage
async def main():
    """Example usage of the AdvancedFraudDetector."""
    detector = AdvancedFraudDetector()
    
    # Example communication data
    test_communication = {
        "communication_id": "test_comm_001",
        "text_content": "URGENT: Your account has been suspended. Click here to verify immediately: http://fake-bank.com/verify",
        "timestamp": "2024-01-15T14:30:00Z",
        "sender_id": "suspicious@example.com",
        "recipient_id": "user@company.com"
    }
    
    # Perform fraud detection
    result = await detector.detect_fraud_comprehensive(test_communication)
    
    print(f"Fraud Detection Result:")
    print(f"Communication ID: {result.communication_id}")
    print(f"Risk Level: {result.risk_level}")
    print(f"Overall Score: {result.overall_risk_score:.3f}")
    print(f"Detected Fraud Types: {result.detected_fraud_types}")
    print(f"Processing Time: {result.processing_time_ms:.2f}ms")
    print(f"Explanation: {result.explanation}")

if __name__ == "__main__":
    asyncio.run(main()) 