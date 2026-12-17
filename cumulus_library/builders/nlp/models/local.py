"""The models we serve from local vLLM containers (see compose-nlp.yaml)."""

import dataclasses

from cumulus_library.builders.nlp.models.base import ProviderModel


@dataclasses.dataclass(frozen=True, kw_only=True)
class LocalModel(ProviderModel):
    """A model as we serve it from a local vLLM container."""

    vllm_name: str  # model name the vLLM server knows it by, e.g. "openai/gpt-oss-120b"
    compose_id: str  # docker service name in compose-nlp.yaml
    env_stem: str  # used to build the CUMULUS_{env_stem}_URL override variable
    port: int  # default port, when not running under docker compose
    batches: bool = False  # vLLM has no batch API


# Keyed by --nlp-model ID
MODELS: dict[str, LocalModel] = {
    "gpt-oss-120b": LocalModel(
        vllm_name="openai/gpt-oss-120b",
        compose_id="gpt-oss-120b",
        env_stem="GPT_OSS_120B",
        port=8086,
    ),
    "llama4-scout": LocalModel(
        vllm_name="nvidia/Llama-4-Scout-17B-16E-Instruct-FP4",
        compose_id="llama4-scout",
        env_stem="LLAMA4_SCOUT",
        port=8087,
    ),
}
