# src/module5_fusion_decision/explainability_generator.py
import json
from src.utils.logger import get_logger

logger = get_logger(__name__)

class ExplainabilityGenerator:
    """
    Conceptual component for generating human-readable explanations for detected threats.
    This class formats the findings from FusionEngine into more narrative explanations.
    """
    def __init__(self):
        logger.info("ExplainabilityGenerator initialized.")

    def generate_explanation(self, overall_risk_score: float, risk_level: str, detected_threats: list, fusion_details: dict) -> str:
        """
        Generates a human-readable explanation based on detected threats and fusion details.
        
        Args:
            overall_risk_score (float): The final numerical risk score.
            risk_level (str): The qualitative risk level (e.g., "HIGH", "CRITICAL").
            detected_threats (list): A list of specific anomalies or threats detected.
            fusion_details (dict): Raw details from the fusion process.
        
        Returns:
            str: A formatted explanation string.
        """
        explanation_parts = [
            f"Overall risk assessment: {risk_level} (Score: {overall_risk_score:.2f})."
        ]

        if detected_threats:
            explanation_parts.append("\nSpecific issues identified:")
            for threat in detected_threats:
                explanation_parts.append(f"- {threat.replace('_', ' ').capitalize()}.")
        else:
            explanation_parts.append("No specific anomalies or threats detected in this communication based on current policies.")

        # Add details from fusion_details for more in-depth explanation
        if "weighted_scores_contribution" in fusion_details:
            explanation_parts.append("\nContributing factors:")
            contributions = fusion_details["weighted_scores_contribution"]
            for factor, value in contributions.items():
                if value > 0.01: # Only include significant contributions
                    explanation_parts.append(f"- {factor.capitalize()} analysis contributed significantly to the score.")

        if "raw_module_results" in fusion_details:
            raw_results = fusion_details["raw_module_results"]
            if "deepfake_authentication_results" in raw_results:
                df_results = raw_results["deepfake_authentication_results"]
                explanation_parts.append("\nDeepfake analysis insights:")
                if df_results.get("image_deepfake_score", 0) > 0.5:
                    explanation_parts.append(f"- Image deepfake score: {df_results['image_deepfake_score']:.2f}. Artifacts: {df_results.get('image_deepfake_artifacts', 'None')}.")
                if df_results.get("voice_deepfake_score", 0) > 0.5:
                    explanation_parts.append(f"- Voice deepfake score: {df_results['voice_deepfake_score']:.2f}. Artifacts: {df_results.get('voice_deepfake_artifacts', 'None')}.")
                if df_results.get("video_deepfake_score", 0) > 0.5:
                    explanation_parts.append(f"- Video deepfake score: {df_results['video_deepfake_score']:.2f}. Artifacts: {df_results.get('video_deepfake_artifacts', 'None')}.")
                if df_results.get("fused_artifacts"):
                     explanation_parts.append(f"- Overall deepfake fusion artifacts: {df_results['fused_artifacts']}.")
            
            # Add other module specific insights if relevant
            # if "context_anomaly_results" in raw_results: ...
            # if "content_analysis_results" in raw_results: ...
            # if "intent_recognition_results" in raw_results: ...


        return " ".join(explanation_parts)

# Example usage (would be called from decision_maker.py after fusion):
# generator = ExplainabilityGenerator()
# example_fusion_details = {
#     "context_score": 0.6,
#     "content_score": 0.2,
#     "intent_score": 0.8,
#     "deepfake_score": 0.9,
#     "weighted_scores_contribution": {"context": 0.12, "content": 0.06, "intent": 0.24, "deepfake": 0.45},
#     "raw_module_results": {
#         "deepfake_authentication_results": {
#             "image_deepfake_score": 0.95,
#             "image_deepfake_artifacts": ["face_swap"],
#             "fused_artifacts": ["cross_modal_lip_sync_mismatch"]
#         }
#     }
# }
# explanation = generator.generate_explanation(
#     overall_risk_score=0.87,
#     risk_level="HIGH",
#     detected_threats=["unusual_sender_behavior", "face_swap", "cross_modal_lip_sync_mismatch"],
#     fusion_details=example_fusion_details
# )
# print(explanation)
