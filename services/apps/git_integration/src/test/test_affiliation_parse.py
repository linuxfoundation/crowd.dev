import pytest

from crowdgit.models.affiliation_info import (
    AffiliationContributor,
    AffiliationOrganizationFields,
    AffiliationParseOutput,
    AffiliationParseRow,
)
from crowdgit.services.affiliation import affiliation_service as module
from crowdgit.services.affiliation.affiliation_service import AffiliationService
from crowdgit.services.llm.bedrock import BedrockResponse

HEADER = "Author,Organization,Score"
CONTRIBUTORS = 600
ROWS = [f"contributor{i},Microsoft,1.00" for i in range(CONTRIBUTORS)]
CONTENT = "\n".join([HEADER, *ROWS])


def _file_content(prompt: str) -> str:
    return prompt.split("<file_content>")[1].split("</file_content>")[0].strip()


def _parse_rows(content: str) -> list[AffiliationParseRow]:
    return [
        AffiliationParseRow(
            contributor=AffiliationContributor(github=line.split(",")[0]),
            organization=AffiliationOrganizationFields(name="Microsoft", domain="microsoft.com"),
        )
        for line in content.splitlines()
        if line != HEADER
    ]


def _response(rows: list[AffiliationParseRow]) -> BedrockResponse[AffiliationParseOutput]:
    output = (
        AffiliationParseOutput(affiliations=rows)
        if rows
        else AffiliationParseOutput(error="not_found")
    )
    return BedrockResponse[AffiliationParseOutput](output=output, cost=0.01)


@pytest.fixture
def service():
    return AffiliationService()


@pytest.mark.asyncio
async def test_every_chunk_carries_the_file_header(service, monkeypatch):
    prompts: list[str] = []

    async def invoke(prompt: str, pydantic_model):
        prompts.append(prompt)
        return _response(_parse_rows(_file_content(prompt)))

    monkeypatch.setattr(module, "invoke_bedrock", invoke)

    entries, _ = await service.parse_affiliations(CONTENT)

    assert len(prompts) > 1
    assert all(_file_content(prompt).startswith(HEADER) for prompt in prompts)
    assert len(entries) == CONTRIBUTORS


@pytest.mark.asyncio
async def test_empty_chunk_keeps_rows_from_other_chunks(service, monkeypatch):
    async def last_chunk_empty(prompt: str, pydantic_model):
        content = _file_content(prompt)
        return _response([] if ROWS[-1] in content else _parse_rows(content))

    monkeypatch.setattr(module, "invoke_bedrock", last_chunk_empty)

    entries, _ = await service.parse_affiliations(CONTENT)

    assert 0 < len(entries) < CONTRIBUTORS


@pytest.mark.asyncio
async def test_headerless_file_does_not_duplicate_its_first_row(service, monkeypatch):
    async def invoke(prompt: str, pydantic_model):
        return _response(_parse_rows(_file_content(prompt)))

    monkeypatch.setattr(module, "invoke_bedrock", invoke)

    entries, _ = await service.parse_affiliations("\n".join(ROWS))

    assert len(entries) == CONTRIBUTORS
