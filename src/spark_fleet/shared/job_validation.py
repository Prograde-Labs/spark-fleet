"""Shared validation for one-shot agent jobs."""

import re
from collections.abc import Mapping, Sequence

from spark_fleet.shared.render import LABEL_DEPLOYMENT, LABEL_RECIPE, LABEL_ROLE

JOB_NAME_PATTERN = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}")
IMAGE_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/:@-]{0,254}")
LABEL_KEY_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
ENV_KEY_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
_REQUIRED_LABELS = (LABEL_DEPLOYMENT, LABEL_RECIPE, LABEL_ROLE)


def validate_name(name: str) -> None:
    if not isinstance(name, str) or not JOB_NAME_PATTERN.fullmatch(name):
        raise ValueError(f"invalid job name: {name!r}")


def validate_image(image: str) -> None:
    if not isinstance(image, str) or not IMAGE_PATTERN.fullmatch(image):
        raise ValueError(f"invalid image reference: {image!r}")


def validate_command(command: Sequence[str]) -> None:
    if isinstance(command, str) or not isinstance(command, Sequence) or not command:
        raise ValueError("command must be a non-empty sequence of arguments")
    for argument in command:
        if not isinstance(argument, str) or not argument:
            raise ValueError(f"invalid command argument: {argument!r}")
        if any(character in argument for character in ("\x00", "\n", "\r")):
            raise ValueError(f"invalid command argument: {argument!r}")


def validate_labels(labels: Mapping[str, str]) -> None:
    if not isinstance(labels, Mapping):
        raise ValueError("labels must be a mapping")
    for key, value in labels.items():
        if not isinstance(key, str) or not LABEL_KEY_PATTERN.fullmatch(key):
            raise ValueError(f"invalid label key: {key!r}")
        if (
            not isinstance(value, str)
            or not value
            or any(character in value for character in ("\x00", "\n", "\r"))
        ):
            raise ValueError(f"invalid label value for {key}: {value!r}")
    missing = [label for label in _REQUIRED_LABELS if label not in labels]
    if missing:
        raise ValueError(f"missing fleet labels: {', '.join(missing)}")


def validate_volume(volume: str) -> None:
    if (
        not isinstance(volume, str)
        or not volume
        or any(character.isspace() for character in volume)
        or "\x00" in volume
    ):
        raise ValueError(f"invalid volume mount: {volume!r}")


def validate_environment(key: str, value: str) -> None:
    if not isinstance(key, str) or not ENV_KEY_PATTERN.fullmatch(key):
        raise ValueError(f"invalid environment key: {key!r}")
    if not isinstance(value, str) or any(character in value for character in ("\x00", "\n", "\r")):
        raise ValueError(f"invalid environment value for {key}: {value!r}")
