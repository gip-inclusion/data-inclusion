import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import (
    Cluster,
    ScoredPair,
)


class FakeMatcher:
    """Returns the clusters it was given, and keeps the records it received."""

    def __init__(self, *, clusters: list[Cluster]) -> None:
        self.clusters = clusters
        self.received = None

    @property
    def params(self):
        raise NotImplementedError

    @classmethod
    def new(cls, *, params):
        raise NotImplementedError

    def fit(self, *, records, labels):
        raise NotImplementedError

    def score_pairs(self, *, records):
        raise NotImplementedError

    def cluster_pairs(self, *, pairs, threshold=None):
        raise NotImplementedError

    def predict(self, *, records):
        self.received = records
        return self.clusters

    def save(self, *, path):
        raise NotImplementedError

    @classmethod
    def load(cls, *, path, params):
        raise NotImplementedError


class ScoringMatcher:
    """Scores pairs as told, and merges the pairs at or above the threshold.

    Keeps the labels it was fitted on.
    """

    def __init__(self, *, scores: dict[tuple[str, str], float], threshold=None) -> None:
        self.scores = scores
        self.threshold = threshold
        self.fitted_on = None

    @property
    def params(self):
        return {"threshold": self.threshold}

    def fit(self, *, records, labels):
        self.fitted_on = labels

    def score_pairs(self, *, records):
        return [
            ScoredPair(left=left, right=right, score=score)
            for (left, right), score in self.scores.items()
        ]

    def cluster_pairs(self, *, pairs, threshold=None):
        threshold = self.threshold if threshold is None else threshold
        return [
            Cluster(members=(pair.left, pair.right), scores=(pair.score, pair.score))
            for pair in pairs
            if pair.score >= threshold
        ]

    def predict(self, *, records):
        return self.cluster_pairs(pairs=self.score_pairs(records=records))


@pytest.fixture
def fake_matcher_factory():
    def factory(*, clusters: list[Cluster]) -> FakeMatcher:
        return FakeMatcher(clusters=clusters)

    return factory


@pytest.fixture
def structure_factory():
    def factory(**overrides) -> dict:
        return {
            "id": "dora-1",
            "source": "dora",
            "nom": "LE PONT",
            "commune": "Mâcon",
            "adresse": "80 Rue de Lyon",
            "latitude": 46.298757,
            "longitude": 4.823484,
            "code_postal": "71000",
            "code_insee": "71270",
            "siret": "31801050100092",
            "telephone": "03 85 39 00 00",
            "courriel": "contact@example.org",
            "date_maj": "2024-02-23",
            **overrides,
        }

    return factory
