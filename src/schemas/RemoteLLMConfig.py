from pydantic import BaseModel


class RemoteLLMConfig(BaseModel):
    """
    Configuration for remote LLM inference.
    """

    model_name: str
    temperature: float
