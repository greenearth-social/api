"""Base abstraction for candidate generators.

Each generator has a unique name and an async `generate` method that returns
a `CandidateResult` containing scored candidates.  Generators are registered
in a global registry so they can be looked up by name from the API layer or
composed with other generators.
"""

from abc import ABC, abstractmethod

from pydantic import BaseModel, Field

from ...models import CandidatePost, MaxAgeHours


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------


class CandidateResult(BaseModel):
    """The output of a candidate generator invocation.

    ``not_run`` means retrieval was skipped because an expected prerequisite
    was absent. Return no candidates and a stable reason for diagnostics;
    the pipeline excludes these skips from success and fill-share metrics.
    Unexpected configuration or dependency failures should raise instead.
    """

    generator_name: str = Field(..., description="Name of the generator that produced these candidates")
    candidates: list[CandidatePost] = Field(default_factory=list)
    status: str = Field(default="success")
    reason: str | None = None
    mode: str = Field(default="primary")


# ---------------------------------------------------------------------------
# Abstract base
# ---------------------------------------------------------------------------

class CandidateGenerator(ABC):
    """Abstract base class for named candidate generators.

    Subclasses must implement `name` (property) and `generate`.
    """

    @property
    @abstractmethod
    def name(self) -> str:
        """Unique name identifying this generator (e.g. ``two_tower``)."""
        ...

    @abstractmethod
    async def generate(
        self,
        es,
        user_did: str,
        num_candidates: int = 100,
        video_only: bool = False,
        exclude_uris: list[str] | None = None,
        max_age_hours: MaxAgeHours = 168,
        require_rankable: bool = False,
    ) -> CandidateResult:
        """Produce candidate posts for the given user.

        Parameters
        ----------
        es:
            An ``AsyncElasticsearch`` client instance.
        user_did:
            The AT Protocol DID of the requesting user.
        num_candidates:
            Maximum number of candidates to return.
        video_only:
            When ``True``, restrict results to posts containing video.
        exclude_uris:
            AT URIs to exclude from results via an ES ``must_not`` filter.
        max_age_hours:
            Maximum candidate-post age based on ``created_at``.
        require_rankable:
            Only count posts with nonblank body text and a MiniLM embedding
            toward the requested allocation.

        Returns
        -------
        CandidateResult
        """
        ...


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------

_generators: dict[str, CandidateGenerator] = {}


def register_generator(gen: CandidateGenerator) -> None:
    """Register a generator instance by its name."""
    _generators[gen.name] = gen


def get_generator(name: str) -> CandidateGenerator | None:
    """Look up a registered generator by name.  Returns ``None`` if not found."""
    return _generators.get(name)


def list_generators() -> list[str]:
    """Return the names of all registered generators."""
    return list(_generators.keys())
