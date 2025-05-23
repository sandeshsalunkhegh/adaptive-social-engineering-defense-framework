# src/module2_context_anomaly/baseline_generator.py
import pandas as pd
import joblib # For saving/loading models
import os
from datetime import datetime, timedelta
import asyncio

from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.cluster import MiniBatchKMeans # Or KMeans

from src.utils.logger import get_logger
from src.database.connection_manager import get_session
from src.database.crud_operations import get_all_ingested_messages
from src.database.models import IngestedMessage # Ensure IngestedMessage is imported
from src.utils.exceptions import DatabaseError, ModelLoadingError

logger = get_logger(__name__)

class BaselineGenerator:
    def __init__(self, baseline_storage_path="models/context_baselines/"):
        self.baseline_storage_path = baseline_storage_path
        os.makedirs(self.baseline_storage_path, exist_ok=True)
        logger.info(f"BaselineGenerator initialized. Baselines will be stored in: {self.baseline_storage_path}")

    async def _get_historical_data(self, days_back: int = 30):
        """Fetches historical communication data from the database asynchronously."""
        logger.info(f"Fetching historical data for the last {days_back} days...")
        end_date = datetime.utcnow()
        start_date = end_date - timedelta(days=days_back)

        try:
            async for session in get_session():
                records = await get_all_ingested_messages(session, start_date=start_date, end_date=end_date, limit=100000) # Fetch more, or implement pagination
                data = []
                for record in records:
                    data.append({
                        'communication_id': record.communication_id,
                        'comm_type': record.comm_type,
                        'sender': record.sender,
                        'recipient': record.recipient,
                        'timestamp': record.timestamp,
                        'subject': record.subject,
                        'content_summary': record.content_summary,
                    })
            logger.info(f"Fetched {len(data)} historical records.")
            return pd.DataFrame(data)
        except Exception as e:
            logger.error(f"Failed to fetch historical data from database: {e}", exc_info=True)
            raise DatabaseError("Failed to fetch historical data for baseline generation.", original_exception=e)

    async def generate_baselines(self, days_for_history: int = 90):
        """Generates and saves baseline profiles asynchronously."""
        df = await self._get_historical_data(days_for_history)
        if df.empty:
            logger.warning("No historical data available to generate baselines.")
            return

        df['timestamp'] = pd.to_datetime(df['timestamp'])
        df['hour_of_day'] = df['timestamp'].dt.hour
        df['day_of_week'] = df['timestamp'].dt.dayofweek # Monday=0, Sunday=6
        df['is_weekend'] = df['day_of_week'].isin([5, 6]).astype(int)
        df['message_length'] = df['content_summary'].fillna('').apply(len)
        df['subject_length'] = df['subject'].fillna('').apply(len)

        # User-specific baselines
        user_baselines = {}
        for user in pd.concat([df['sender'].dropna(), df['recipient'].dropna()]).unique():
            user_df = df[(df['sender'] == user) | (df['recipient'] == user)]
            if not user_df.empty:
                avg_hour = user_df['hour_of_day'].mean()
                std_hour = user_df['hour_of_day'].std()
                avg_msg_len = user_df['message_length'].mean()
                std_msg_len = user_df['message_length'].std()

                comm_type_dist = user_df['comm_type'].value_counts(normalize=True).to_dict()

                user_baselines[user] = {
                    'avg_hour_of_day': avg_hour,
                    'std_hour_of_day': std_hour,
                    'avg_message_length': avg_msg_len,
                    'std_message_length': std_msg_len,
                    'comm_type_distribution': comm_type_dist,
                    # Add common phrases or other user-specific features if needed
                    # 'common_phrases': ['meeting', 'update']
                }
        try:
            joblib.dump(user_baselines, os.path.join(self.baseline_storage_path, "user_baselines.pkl"))
            logger.info(f"User baselines generated and saved successfully for {len(user_baselines)} users.")
        except Exception as e:
            logger.error(f"Failed to save user baselines: {e}", exc_info=True)
            raise ModelLoadingError("Failed to save user baselines.", original_exception=e)


        # Organizational baseline
        org_baseline = {
            'overall_avg_hour': df['hour_of_day'].mean(),
            'overall_std_hour': df['hour_of_day'].std(),
            'overall_comm_type_distribution': df['comm_type'].value_counts(normalize=True).to_dict()
        }
        try:
            joblib.dump(org_baseline, os.path.join(self.baseline_storage_path, "org_baseline.pkl"))
            logger.info("Organizational baseline generated and saved.")
        except Exception as e:
            logger.error(f"Failed to save organizational baseline: {e}", exc_info=True)
            raise ModelLoadingError("Failed to save organizational baseline.", original_exception=e)


        # Topic model baselines
        logger.info("Generating topic model baselines...")
        texts = df['content_summary'].fillna('').tolist()
        valid_texts = [text for text in texts if text and text.strip()] # Filter out empty strings
        if valid_texts:
            vectorizer = TfidfVectorizer(max_features=1000, stop_words='english')
            text_vectors = vectorizer.fit_transform(valid_texts)

            num_topics = 5 # Example: Cluster into 5 topics
            if text_vectors.shape[0] < num_topics:
                logger.warning(f"Not enough data ({text_vectors.shape[0]} samples) to generate {num_topics} topics. Skipping topic modeling.")
            else:
                try:
                    kmeans = MiniBatchKMeans(n_clusters=num_topics, random_state=42, n_init=10)
                    kmeans.fit(text_vectors)

                    topic_centroids = {}
                    for i in range(num_topics):
                        # For more meaningful names, you'd extract top words for each cluster
                        topic_centroids[f"topic_{i}"] = kmeans.cluster_centers_[i]

                    joblib.dump(vectorizer, os.path.join(self.baseline_storage_path, "tfidf_vectorizer.pkl"))
                    joblib.dump(topic_centroids, os.path.join(self.baseline_storage_path, "topic_centroids.pkl"))
                    logger.info(f"Topic model baselines generated for {num_topics} topics.")
                except Exception as e:
                    logger.error(f"Failed to generate or save topic model baselines: {e}", exc_info=True)
                    raise ModelLoadingError("Failed to generate/save topic model baselines.", original_exception=e)
        else:
            logger.warning("No valid text content available for topic modeling.")

if __name__ == "__main__":
    async def main():
        generator = BaselineGenerator()
        logger.info("Starting baseline generation process...")
        try:
            await generator.generate_baselines(days_for_history=30) # Use more data in production
            logger.info("Baseline generation process finished successfully.")
        except Exception as e:
            logger.error(f"Baseline generation failed: {e}", exc_info=True)

    asyncio.run(main())
