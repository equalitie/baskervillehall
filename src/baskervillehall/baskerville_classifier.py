from sklearn.model_selection import train_test_split
import shap
from baskervillehall.feature_extractor import FeatureExtractor
import logging
import pandas as pd
import numpy as np
from sklearn.metrics import (
    average_precision_score, precision_recall_curve,
    precision_score, recall_score, f1_score, classification_report
)
import xgboost as xgb
import matplotlib.pyplot as plt


class BaskervilleClassifier(object):
    def __init__(
            self,
            n_estimators=1000,
            features=None,
            categorical_features=None,
            pca_feature=False,
            datetime_format='%Y-%m-%d %H:%M:%S',
            learning_rate=0.04,
            early_stopping_rounds=20,
            feature_weights_boost=None,
            feature_weights_reduce=None,
            logger=None,
    ):
        super().__init__()
        self.logger = logger if logger else logging.getLogger(self.__class__.__name__)

        self.n_estimators = n_estimators
        self.learning_rate = learning_rate
        self.early_stopping_rounds = early_stopping_rounds

        # Feature weights for rebalancing model
        # Boost timing/behavior features, reduce fingerprint features
        if feature_weights_boost is None:
            self.feature_weights_boost = {
                'interval_cv': 15.0,             # Critical timing pattern (×3 increase!)
                'entropy': 10.0,                 # Content diversity (×2.5 increase!)
                'interval_consistency': 8.0,     # Timing regularity (×2.7 increase!)
                'unique_path_to_request_ratio': 5.0,  # Path diversity
                'request_rate': 4.0,             # Scraping speed
                'unique_path_rate': 4.0,         # Path access pattern
                'request_interval_std': 3.0,     # Timing variance
                'request_interval_average': 3.0, # Base timing
            }
        else:
            self.feature_weights_boost = feature_weights_boost

        if feature_weights_reduce is None:
            self.feature_weights_reduce = {
                'ua_score': 0.1,                 # EXTREME reduction! (was 0.3)
                'cipher_type': 0.1,              # EXTREME reduction! (was 0.3)
                'fingerprints_score': 0.1,       # Fingerprint signal
                'valid_browser_ciphers': 0.2,    # Fingerprint signal
                'num_ciphers': 0.3,              # Browser indicator
                'headless_ua': 0.3,              # Fingerprint signal
                'short_ua': 0.3,                 # Fingerprint signal
                'weak_cipher': 0.3,              # Fingerprint signal
            }
        else:
            self.feature_weights_reduce = feature_weights_reduce

        # Default numeric features if not provided
        if features is None:
            features = [
                'request_rate', 'post_rate', 'request_interval_average',
                'request_interval_std', 'response4xx_to_request_ratio',
                'response5xx_to_request_ratio', 'top_page_to_request_ratio',
                'unique_path_rate', 'unique_path_to_request_ratio',
                'unique_query_rate',
                # 'unique_query_to_unique_path_ratio',  # Removed: meaningless after full_url change (always ≈1.0 for APIs)
                # Domain-specific content features (removed - vary by site architecture):
                # 'image_to_html_ratio', 'js_to_html_ratio', 'css_to_html_ratio',  # SPA vs static vs API
                # 'path_depth_average', 'path_depth_std',  # Flat vs deep URL structure
                # 'payload_size_log_average',  # JSON API vs HTML vs images
                # 'api_ratio',  # Backend API vs frontend site
                'entropy',
                # 'num_requests', 'duration',
                'edge_count',
                # 'static_ratio',  # Removed: penalizes API endpoints (no CSS/JS) as bots
                'num_ciphers',
                # 'num_languages',  # Removed: Cloudflare only logs primary language (always 1), incompatible with training data
                # ua_score, short_ua: removed (Dec 2026), they are computed from the UA string like
                # the old UA-based labels and let the model read the label instead of behaviour.
                'hour_bucket', 'odd_hour', 'fingerprints_score',
                'interval_cv', 'interval_consistency',
                'rate_499',
                # Binary browser-fingerprint features — numeric (0/1), NOT categorical.
                # headless_ua, bot_ua, ai_bot_ua: excluded — they ARE the training labels
                # (label leakage). The model learns behavioral correlates of these instead.
                # verified_bot: excluded — always 0 in training (pre-filtered).
                'valid_browser_ciphers', 'weak_cipher',
                # entropy is already listed above (line 80). No duplicate needed.
            ]

        # Default categorical features if not provided.
        # FeatureExtractor only supports: country, cipher, cipher_type, datacenter_asn, timezone.
        # Binary flags (headless_ua, bot_ua, etc.) are numeric features above, not categorical.
        if categorical_features is None:
            categorical_features = [
                'cipher_type',    # Normalized cipher family
                'datacenter_asn', # ASN of the datacenter
            ]

        # Feature extractor (numeric + categorical)
        self.feature_extractor = FeatureExtractor(
            features=features,
            categorical_features=categorical_features,
            pca_feature=pca_feature,
            datetime_format=datetime_format,
            normalize=False,
            use_onehot_encoding=False,
            logger=self.logger
        )

        # Model & training artifacts
        self.model = None
        self.best_round = None
        self.threshold = None
        self.best_f1 = None
        self.aucpr_test = None

        # CV learning curves (train vs cv)
        self.train_mean = None
        self.test_mean = None
        self.train_std = None
        self.test_std = None

        # Threshold scan curves on test
        self.thresholds = None
        self.precisions = None
        self.recalls = None

        # PR-curve on test set
        self.pr_precision = None
        self.pr_recall = None

        # SHAP explainer
        self.explainer = None

    def clear_embeddings(self):
        """Clear any PCA / embedding state in the feature extractor (if used)."""
        self.feature_extractor.clear_embeddings()

    def get_all_features(self):
        """Return the full list of feature names (numeric + categorical + optional PCA)."""
        return self.feature_extractor.get_all_features()

    def predict_proba(self, sessions):
        """Return raw bot probability scores (0..1) for a list of sessions."""
        X_np = self.feature_extractor.transform(sessions)
        dX = xgb.DMatrix(X_np, feature_names=self.get_all_features())
        return self.model.predict(dX)

    def fit(self, sessions, y):
        """
        Convenience wrapper: compute features from raw sessions and then call fit_on_features.
        This is memory-heavy if 'sessions' is large. For big datasets prefer fit_on_features().
        """
        self.logger.info("Extracting features...")
        X = self.feature_extractor.fit_transform(sessions)
        return self.fit_on_features(X, y)

    def fit_on_features(self, X, y):
        """
        Train the classifier on precomputed features X (numpy array or DataFrame) and labels y.

        X:
            - numpy array of shape (n_samples, n_features) with feature order exactly matching
              self.get_all_features(), or
            - pandas DataFrame with matching columns (will be reordered if needed).
        y:
            - array-like of shape (n_samples,)
        """
        self.logger.info("Fitting Baskerville classifier...")
        self.logger.info("Preparing dataset...")
        # Train/test split (stratified because of heavy class imbalance)
        X_train, X_test, y_train, y_test = train_test_split(
            X, y,
            test_size=0.4,
            random_state=42,
            stratify=y
        )

        # Convert to DataFrame to keep feature names
        X_train = pd.DataFrame(X_train, columns=self.get_all_features())
        X_test = pd.DataFrame(X_test, columns=self.get_all_features())

        # Compute scale_pos_weight from train only (class imbalance handling)
        pos = (y_train == 1).sum()
        neg = (y_train == 0).sum()
        scale_pos_weight = neg / max(1, pos)
        # Сильно уменьшаем агрессивность - короткие сессии людей имеют низкий entropy
        scale_pos_weight = scale_pos_weight * 0.5

        # Feature weights to rebalance model:
        # - Boost timing/behavior features (interval_cv, entropy, consistency patterns)
        # - Reduce fingerprint features (ua_score, cipher_type) which dominate SHAP
        feature_names = self.get_all_features()
        feature_weights = np.ones(len(feature_names))

        # Apply weights from parameters
        for i, fname in enumerate(feature_names):
            if fname in self.feature_weights_boost:
                feature_weights[i] = self.feature_weights_boost[fname]
            elif fname in self.feature_weights_reduce:
                feature_weights[i] = self.feature_weights_reduce[fname]

        self.logger.info(f"Feature weights applied:")
        for i, fname in enumerate(feature_names):
            if feature_weights[i] != 1.0:
                self.logger.info(f"  {fname:40s} weight={feature_weights[i]:.1f}")

        # XGBoost params for CV and final training
        cv_params = {
            "objective": "binary:logistic",
            "eval_metric": "aucpr",
            "tree_method": "hist",
            "learning_rate": self.learning_rate,
            "max_depth": 6,
            "min_child_weight": 5,
            "subsample": 0.8,
            "colsample_bytree": 0.8,
            "gamma": 0.1,
            "lambda": 1.0,
            "alpha": 0.0,
            "scale_pos_weight": scale_pos_weight,
            "max_delta_step": 1,
            "seed": 77,
        }

        # CV with early stopping to find best num_boost_round
        dtrain = xgb.DMatrix(X_train, label=y_train, feature_weights=feature_weights)
        self.logger.info("Training model...")
        cv = xgb.cv(
            params=cv_params,
            dtrain=dtrain,
            num_boost_round=self.n_estimators,
            nfold=5,
            stratified=True,
            metrics=('aucpr',),
            early_stopping_rounds=self.early_stopping_rounds,
            verbose_eval=True,
        )

        self.best_round = cv.shape[0]
        self.logger.info(f"Best num_boost_round (CV): {self.best_round}")

        # Store learning curves for later plotting
        self.train_mean = cv['train-aucpr-mean'].values
        self.test_mean = cv['test-aucpr-mean'].values
        self.train_std = cv['train-aucpr-std'].values
        self.test_std = cv['test-aucpr-std'].values

        # Train final model on full train data with best_round
        self.logger.info(f"Training final model...")
        self.model = xgb.train(
            params=cv_params,
            dtrain=dtrain,
            num_boost_round=self.best_round
        )

        # Evaluate on test set
        dtest = xgb.DMatrix(X_test)
        y_proba = self.model.predict(dtest)

        self.aucpr_test = average_precision_score(y_test, y_proba)
        self.logger.info(f"AUC-PR (test): {self.aucpr_test:.5f}")

        # Find optimal threshold by F1
        thresholds = np.linspace(0.01, 0.99, 99)
        f1s = [f1_score(y_test, (y_proba > t).astype(int), zero_division=0) for t in thresholds]
        best_idx = int(np.argmax(f1s))
        self.thresholds = thresholds
        self.threshold = thresholds[best_idx]
        self.best_f1 = f1s[best_idx]
        self.logger.info(f"Best threshold by F1: {self.threshold:.3f} | F1={self.best_f1:.3f}")

        # Log classification report at the chosen threshold
        y_pred_best = (y_proba > self.threshold).astype(int)
        self.logger.info("\nClassification report @ best threshold:")
        self.logger.info("\n" + classification_report(y_test, y_pred_best, digits=3))

        # PR-curve for test set
        pr_precision, pr_recall, _ = precision_recall_curve(y_test, y_proba)
        self.pr_precision = pr_precision
        self.pr_recall = pr_recall

        # Precision & Recall vs threshold
        self.precisions = [
            precision_score(y_test, (y_proba > t).astype(int), zero_division=0)
            for t in thresholds
        ]
        self.recalls = [
            recall_score(y_test, (y_proba > t).astype(int), zero_division=0)
            for t in thresholds
        ]

        # SHAP explainer for model interpretability
        self.explainer = shap.TreeExplainer(self.model)

    def _bot_score_from_proba(self, proba: np.ndarray) -> np.ndarray:
        """
        Convert raw P(bot) probabilities into Cloudflare-style bot scores (1..99):

          - 1   → almost certainly bot
          - 2–29 → likely automated
          - 30–99 → likely human
          - higher score → more human-like

        Uses self.threshold as the boundary between automated / human traffic.
        """
        p = proba.astype(float)
        t = float(self.threshold)

        # Debug: log raw probabilities
        if len(p) > 0:
            self.logger.info(f"[_bot_score_from_proba] Raw proba: min={p.min():.6f}, max={p.max():.6f}, "
                            f"mean={p.mean():.6f}, std={p.std():.6f}, threshold={t:.6f}")

        # Default: all scores = 50, just in case threshold is degenerate
        score = np.full_like(p, 50.0, dtype=float)

        # Edge cases: if threshold is badly defined
        eps = 1e-9
        if t <= eps:
            # Threshold ≈ 0 → use simple monotonic mapping human_score = 1 - p
            score = 1.0 + (1.0 - p) * 98.0
        elif t >= 1.0 - eps:
            # Threshold ≈ 1 → almost everything is "human"
            score = 99.0 - p * 98.0
        else:
            # p <= t → map to [30..99] (likely human)
            mask_human = p <= t
            if mask_human.any():
                score[mask_human] = 30.0 + (t - p[mask_human]) * 69.0 / t

            # p > t → map to [1..29] (automated / likely automated)
            mask_bot = ~mask_human
            if mask_bot.any():
                score[mask_bot] = 1.0 + (1.0 - p[mask_bot]) * 28.0 / (1.0 - t)

        # Clip to [1, 99] and convert to integers
        score = np.clip(score, 1.0, 99.0)
        score_int = score.astype(int)

        # Debug: log final scores
        if len(score_int) > 0:
            unique, counts = np.unique(score_int, return_counts=True)
            self.logger.info(f"[_bot_score_from_proba] Final scores: min={score_int.min()}, max={score_int.max()}, "
                            f"mean={score_int.mean():.1f}, unique_values={len(unique)}")
            if len(unique) <= 10:
                score_dist = ", ".join([f"{val}:{cnt}" for val, cnt in zip(unique, counts)])
                self.logger.info(f"[_bot_score_from_proba] Score distribution: {score_dist}")

        return score_int

    def transform(self, sessions, use_shapley=True):
        """
        Apply model to new sessions:
        - Extract features
        - Predict probabilities & class labels using stored threshold
        - Optionally compute SHAP values
        - Return (y_pred, shap_values, X_df)
        """
        # Feature extraction
        X_np = self.feature_extractor.transform(sessions)

        # Debug: log feature statistics to check if features vary
        if len(X_np) > 0:
            self.logger.info(f"[transform] Features shape: {X_np.shape}")
            self.logger.info(f"[transform] Features stats: min={X_np.min():.4f}, max={X_np.max():.4f}, "
                           f"mean={X_np.mean():.4f}, std={X_np.std():.4f}")
            # Log first session's features
            if len(X_np) > 0:
                features_first = X_np[0]
                self.logger.info(f"[transform] First session features (first 10): {features_first[:10]}")

        # Predictions
        dX = xgb.DMatrix(X_np, feature_names=self.get_all_features())
        y_proba = self.model.predict(dX)
        y_pred = (y_proba > self.threshold).astype(int)

        bot_score = self._bot_score_from_proba(y_proba)

        # Debug logging for bot_score distribution
        if len(y_proba) > 0:
            self.logger.info(f"y_proba stats: min={y_proba.min():.4f}, max={y_proba.max():.4f}, "
                            f"mean={y_proba.mean():.4f}, median={np.median(y_proba):.4f}")
            self.logger.info(f"bot_score stats: min={bot_score.min()}, max={bot_score.max()}, "
                            f"mean={bot_score.mean():.1f}, median={np.median(bot_score):.1f}")
            self.logger.info(f"threshold={self.threshold:.4f}")

        # SHAP values (can be expensive, so controlled by flag)
        if use_shapley and self.explainer is not None:
            shap_values = self.explainer.shap_values(X_np)
        else:
            shap_values = None

        # Features as DataFrame
        X_df = pd.DataFrame(X_np, columns=self.get_all_features())

        return y_pred, bot_score, shap_values, X_df

    # ===========================
    # Plotting helpers for Jupyter
    # ===========================

    def plot_learning_curves(self, ax=None, show_best_round=True):
        """
        Plot train vs cv-test AUC-PR over boosting rounds (from xgb.cv).
        """
        if self.train_mean is None or self.test_mean is None:
            raise RuntimeError("Model is not fitted yet.")

        x = np.arange(1, len(self.train_mean) + 1)

        created_fig = False
        if ax is None:
            fig, ax = plt.subplots(figsize=(8, 5))
            created_fig = True

        ax.plot(x, self.train_mean, label="train AUC-PR")
        ax.fill_between(
            x,
            self.train_mean - self.train_std,
            self.train_mean + self.train_std,
            alpha=0.15
        )
        ax.plot(x, self.test_mean, label="cv test AUC-PR")
        ax.fill_between(
            x,
            self.test_mean - self.test_std,
            self.test_mean + self.test_std,
            alpha=0.15
        )

        if show_best_round and self.best_round is not None:
            ax.axvline(self.best_round, linestyle="--", label=f"best_round={self.best_round}")

        ax.set_xlabel("Boosting round")
        ax.set_ylabel("AUC-PR")
        ax.set_title("Learning curves (train vs cv test)")
        ax.grid(True)
        ax.legend()

        if created_fig:
            plt.show()

    def plot_pr_curve(self, ax=None):
        """
        Plot Precision–Recall curve on the held-out test set.
        """
        if self.pr_precision is None or self.pr_recall is None:
            raise RuntimeError("PR curve data not available. Run fit() first.")

        created_fig = False
        if ax is None:
            fig, ax = plt.subplots(figsize=(7, 5))
            created_fig = True

        ax.plot(self.pr_recall, self.pr_precision)
        ax.set_xlabel("Recall")
        ax.set_ylabel("Precision")
        title = "Precision–Recall curve (test)"
        if self.aucpr_test is not None:
            title += f" | AUC-PR={self.aucpr_test:.4f}"
        ax.set_title(title)
        ax.grid(True)

        if created_fig:
            plt.show()

    def plot_threshold_curves(self, ax=None):
        """
        Plot Precision, Recall and F1 as a function of classification threshold (on test set).
        """
        if self.thresholds is None or self.precisions is None or self.recalls is None:
            raise RuntimeError("Threshold curves not available. Run fit() first.")

        thresholds = np.array(self.thresholds)
        precisions = np.array(self.precisions)
        recalls = np.array(self.recalls)
        f1s = 2 * precisions * recalls / (precisions + recalls + 1e-9)

        created_fig = False
        if ax is None:
            fig, ax = plt.subplots(figsize=(8, 5))
            created_fig = True

        ax.plot(thresholds, precisions, label="Precision")
        ax.plot(thresholds, recalls, label="Recall")
        ax.plot(thresholds, f1s, label="F1")

        if self.threshold is not None:
            ax.axvline(self.threshold, linestyle="--", label=f"Best thr={self.threshold:.2f}")

        ax.set_xlabel("Threshold")
        ax.set_ylabel("Score")
        ax.set_title("Precision / Recall / F1 vs Threshold (test)")
        ax.grid(True)
        ax.legend()

        if created_fig:
            plt.show()

    # ===========================
    # Feature importance
    # ===========================

    def get_feature_importance(self, importance_type="gain", top_n=None):
        """
        Return a DataFrame with feature importance.
        importance_type: 'gain', 'weight', 'cover', 'total_gain', 'total_cover'
        """
        if self.model is None:
            raise RuntimeError("Model is not fitted yet.")

        booster = self.model  # xgb.Booster
        score = booster.get_score(importance_type=importance_type)

        df = pd.DataFrame(
            {"feature": list(score.keys()), "importance": list(score.values())}
        ).sort_values("importance", ascending=False)

        if top_n is not None:
            df = df.head(top_n)

        return df
