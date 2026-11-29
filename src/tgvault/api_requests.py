from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator
from pydantic_core import PydanticCustomError

from .message_range import MAX_MESSAGE_ID


def nonblank(value: str) -> str:
    if not value.strip():
        raise PydanticCustomError("blank", "Blank string")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise PydanticCustomError("string_unicode", "Invalid Unicode string") from None
    return value


def session_name(value: str) -> str:
    # A session filename includes the eight-byte ".session" suffix.
    if len(value.encode("utf-8")) > 247:
        raise PydanticCustomError("session_name_length", "Session filename is too long")
    return value


def nonzero(value: int) -> int:
    if value == 0:
        raise PydanticCustomError("zero_id", "Zero is not a peer ID")
    return value


NonblankString = Annotated[str, AfterValidator(nonblank)]
PeerId = Annotated[int, Field(ge=-(2**63), le=2**63 - 1), AfterValidator(nonzero)]
MessageId = Annotated[int, Field(ge=1, le=MAX_MESSAGE_ID)]
ClockTime = Annotated[str, Field(pattern=r"^(?:[01][0-9]|2[0-3]):[0-5][0-9]$")]


class RequestBody(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", allow_inf_nan=False)


class UnlockBody(RequestBody):
    passphrase: NonblankString


class InitBody(UnlockBody):
    passphrase: Annotated[NonblankString, Field(min_length=12)]
    target_channel: PeerId
    index_channel: PeerId


class ScanBody(RequestBody):
    source_chat: PeerId
    min_id: MessageId
    max_id: MessageId
    sender_id: PeerId | None = None

    @field_validator("sender_id")
    @classmethod
    def validate_sender_id(cls, value: int | None) -> int:
        if value is None:
            raise PydanticCustomError("null_value", "Null is not allowed")
        return value


class ArchiveBody(ScanBody):
    target_channel: PeerId


class JobStartBody(ArchiveBody):
    trial: bool = False


class SettingsBody(RequestBody):
    delay_min_s: Annotated[float, Field(ge=0.5, le=120)]
    delay_max_s: Annotated[float, Field(ge=0.5, le=120)]
    bytes_per_day: Annotated[int, Field(ge=1024**3, le=200 * 1024**3)]
    download_bytes_per_day: Annotated[int, Field(ge=1024**3, le=200 * 1024**3)] = 10 * 1024**3
    messages_per_day: Annotated[int, Field(ge=50, le=20000)]
    window_enabled: bool = False
    window_start: ClockTime
    window_end: ClockTime
    flood_wait_max_s: Annotated[int, Field(ge=10, le=3600)]
    media_types: Annotated[list[Literal["photo", "video", "audio", "voice", "document"]],
                           Field(min_length=1, max_length=5)] | None = None


class LoginStartBody(RequestBody):
    name: Annotated[NonblankString, AfterValidator(session_name), Field(pattern=r"^[^/\\\x00-\x1f\x7f]+$")]
    phone: Annotated[str, Field(pattern=r"^\+?[0-9][0-9 ()-]{0,31}$")]


class LoginCodeBody(RequestBody):
    login_id: NonblankString
    code: Annotated[str, Field(pattern=r"^[0-9]+$")]


class LoginPasswordBody(RequestBody):
    login_id: NonblankString
    password: NonblankString
