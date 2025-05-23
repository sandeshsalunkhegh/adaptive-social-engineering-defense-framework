# src/module5_fusion_decision/threat_classifier.py
from src.utils.logger import get_logger

logger = get_logger(__name__)

class ThreatClassifier:
    """
    Component for classifying the overall threat level based on a risk score.
    Provides reusable classification rules, typically used by FusionEngine.
    """
    def __init__(self):
        logger.info("ThreatClassifier initialized.")

    def classify_risk_level(self, overall_score: float) -> str:
        """
        Assigns a qualitative risk level based on the numerical overall risk score.
        The score is expected to be normalized between 0 and 1.
        
        Args:
            overall_score (float): The numerical overall risk score (0 to 1).
            
        Returns:
            str: The qualitative risk level (e.g., "CRITICAL", "HIGH", "MEDIUM", "LOW", "SAFE").
        """
        # Ensure score is within expected range
        score = max(0.0, min(1.0, overall_score))

        if score >= 0.9:
            return "CRITICAL"
        elif score >= 0.7:
            return "HIGH"
        elif score >= 0.4:
            return "MEDIUM"
        elif score >= 0.1:
            return "LOW"
        else:
            return "SAFE"

# Example usage (would be called from fusion_engine.py):
# classifier = ThreatClassifier()
# risk = classifier.classify_risk_level(0.75)
# print(f"Risk Level for 0.75: {risk}") # Output: HIGH

# risk_critical = classifier.classify_risk_level(0.92)
# print(f"Risk Level for 0.92: {risk_critical}") # Output: CRITICAL

# risk_safe = classifier.classify_risk_level(0.05)
# print(f"Risk Level for 0.05: {risk_safe}") # Output: SAFE
