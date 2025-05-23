# src/module5_fusion_decision/score_aggregator.py
from src.utils.logger import get_logger

logger = get_logger(__name__)

class ScoreAggregator:
    """
    Component for aggregating scores from various analysis modules.
    Provides reusable aggregation strategies, typically used by FusionEngine.
    """
    def __init__(self):
        logger.info("ScoreAggregator initialized.")

    def aggregate_scores(self, scores: dict, weights: dict = None) -> float:
        """
        Aggregates a dictionary of scores using a weighted sum.
        If no specific weights are provided for a score, it defaults to 0.0 contribution.
        Scores are expected to be between 0 and 1.
        
        Args:
            scores (dict): A dictionary where keys are score names (e.g., "context_score")
                           and values are the numerical scores (float).
            weights (dict, optional): A dictionary where keys match score names and values
                                      are the corresponding weights (float). If None, defaults to 
                                      equal weighting (simple average).
        
        Returns:
            float: The aggregated score, typically normalized between 0 and 1.
        """
        if not scores:
            logger.debug("No scores provided for aggregation, returning 0.0.")
            return 0.0

        if weights is None:
            # Simple average if no weights provided or if all weights are zero
            if not scores: return 0.0
            return sum(scores.values()) / len(scores)
        
        # Weighted sum
        weighted_sum = 0.0
        total_effective_weight = 0.0
        
        for key, score in scores.items():
            # Ensure score is within valid range (0-1)
            score = max(0.0, min(1.0, score)) 
            
            weight = weights.get(key, 0.0)
            if weight < 0: # Prevent negative weights
                logger.warning(f"Negative weight ({weight}) detected for key '{key}'. Treating as 0.")
                weight = 0.0

            weighted_sum += score * weight
            total_effective_weight += weight
        
        if total_effective_weight == 0:
            logger.warning("Total effective weight is zero for aggregation, returning 0.0 (check weights configuration).")
            # Fallback to simple average if all provided weights are zero or keys don't match
            if scores:
                return sum(scores.values()) / len(scores)
            return 0.0
        
        aggregated_score = weighted_sum / total_effective_weight
        
        # Ensure the final aggregated score is also within 0-1
        return max(0.0, min(1.0, aggregated_score))

# Example usage (would be called from fusion_engine.py):
# aggregator = ScoreAggregator()
# combined_score = aggregator.aggregate_scores(
#     {"context_score": 0.5, "content_score": 0.7, "deepfake_score": 0.9},
#     {"context_score": 0.2, "content_score": 0.3, "deepfake_score": 0.5}
# )
# print(f"Combined Score: {combined_score}") # Example output: ~0.7625

# combined_score_no_weights = aggregator.aggregate_scores(
#     {"score1": 0.8, "score2": 0.6}
# )
# print(f"Combined Score (no weights): {combined_score_no_weights}") # Example output: 0.7
