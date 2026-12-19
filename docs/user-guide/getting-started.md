# Getting Started

This guide will help you get started with the AIBS Informatics AWS Lambda library.

## Installation

### Using pip

```bash
pip install aibs-informatics-aws-lambda
```

### Using uv

```bash
uv add aibs-informatics-aws-lambda
```

### Pre-releases

Ahead of some releases, a pre-release such as `1.3.0a1` (alpha), `1.3.0b1` (beta) or `1.3.0rc1` (release candidate) is published to PyPI for early testing.
pip and uv never pick a pre-release unless you ask for one, so the commands above always install the newest final release.
To try a pre-release:

```bash
# A specific pre-release
pip install aibs-informatics-aws-lambda==1.3.0a1

# The newest version, pre-releases included
pip install --pre --upgrade aibs-informatics-aws-lambda
uv add --prerelease allow --upgrade-package aibs-informatics-aws-lambda aibs-informatics-aws-lambda
```

Without `--upgrade` (pip) or `--upgrade-package` (uv), an installed or locked final release is kept, because it already satisfies the requirement.

In a uv project, the following in `pyproject.toml` allows pre-releases for every resolve:

```toml
[tool.uv]
prerelease = "allow"
```

An existing `uv.lock` keeps its version until you run `uv lock --upgrade-package aibs-informatics-aws-lambda`.

Pre-releases have no versioned docs of their own; the `dev` docs follow `main`.
Pin a final release for anything you depend on.

## Basic Concepts

### Lambda Handlers

The `LambdaHandler` class provides a base class for creating strongly typed lambda functions with features like serialization/deserialization, logging, and metrics.

```python
from aibs_informatics_core.models.base import PydanticBaseModel
from aibs_informatics_aws_lambda.common.handler import LambdaHandler

class MyRequest(PydanticBaseModel):
    name: str

class MyResponse(PydanticBaseModel):
    message: str

class MyHandler(LambdaHandler[MyRequest, MyResponse]):
    def handle(self, request: MyRequest) -> MyResponse:
        return MyResponse(message=f"Hello, {request.name}!")

# Create handler function for AWS Lambda
handler = MyHandler.get_handler()
```

### API Gateway Handlers

For API Gateway integrations, use `ApiLambdaHandler`:

```python
from dataclasses import dataclass
from aibs_informatics_core.models.base import PydanticBaseModel
from aibs_informatics_aws_lambda.common.api.handler import ApiLambdaHandler

class UserRequest(PydanticBaseModel):
    user_id: str

class UserResponse(PydanticBaseModel):
    name: str
    email: str

@dataclass
class GetUserHandler(ApiLambdaHandler[UserRequest, UserResponse]):
    @classmethod
    def route_rule(cls) -> str:
        return "/users/{user_id}"

    @classmethod
    def route_method(cls) -> str:
        return "GET"

    def handle(self, request: UserRequest) -> UserResponse:
        # Fetch user and return response
        return UserResponse(name="John Doe", email="john@example.com")
```

### Using Built-in Handlers

The library provides several ready-to-use handlers for common tasks:

```python
from aibs_informatics_aws_lambda.handlers.data_sync.operations import GetJSONFromFileHandler

# Use directly as a Lambda handler
handler = GetJSONFromFileHandler().get_handler()
```

## Next Steps

- Learn about [CLI Usage](cli-usage.md) for local testing
- Explore the [API Reference](../api/index.md) for detailed documentation
- See the [Developer Guide](../developer/index.md) for contribution guidelines
