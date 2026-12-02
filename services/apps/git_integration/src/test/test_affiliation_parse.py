import pytest

from crowdgit.errors import AffiliationAnalysisError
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
CONTENT = "\n".join([HEADER, *(f"contributor{i},Microsoft,1.00" for i in range(CONTRIBUTORS))])
COST_PER_CALL = 0.01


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
    return BedrockResponse[AffiliationParseOutput](output=output, cost=COST_PER_CALL)


def _fake_bedrock(prompts: list[str], failures_per_later_chunk: int = 0):
    attempts: dict[str, int] = {}

    async def invoke(prompt: str, pydantic_model):
        prompts.append(prompt)
        content = _file_content(prompt)
        attempts[content] = attempts.get(content, 0) + 1
        is_first_chunk = "contributor0," in content
        if not is_first_chunk and attempts[content] <= failures_per_later_chunk:
            return _response([])
        return _response(_parse_rows(content))

    return invoke


@pytest.fixture
def service():
    return AffiliationService()


@pytest.mark.asyncio
async def test_every_chunk_carries_the_file_header(service, monkeypatch):
    prompts: list[str] = []
    monkeypatch.setattr(module, "invoke_bedrock", _fake_bedrock(prompts))

    entries, _ = await service.parse_affiliations(CONTENT)

    assert len(prompts) > 1
    assert all(_file_content(prompt).startswith(HEADER) for prompt in prompts)
    assert len(entries) == CONTRIBUTORS


@pytest.mark.asyncio
async def test_empty_chunk_is_retried(service, monkeypatch):
    prompts: list[str] = []
    failures = AffiliationService.MAX_CHUNK_ATTEMPTS - 1
    monkeypatch.setattr(module, "invoke_bedrock", _fake_bedrock(prompts, failures))

    entries, cost = await service.parse_affiliations(CONTENT)

    assert len(entries) == CONTRIBUTORS
    assert cost == pytest.approx(COST_PER_CALL * len(prompts))


@pytest.mark.asyncio
async def test_chunk_still_empty_after_all_attempts_marks_the_file_unusable(service, monkeypatch):
    prompts: list[str] = []
    failures = AffiliationService.MAX_CHUNK_ATTEMPTS
    monkeypatch.setattr(module, "invoke_bedrock", _fake_bedrock(prompts, failures))

    with pytest.raises(AffiliationAnalysisError) as error:
        await service.parse_affiliations(CONTENT)

    assert error.value.retain_file_hash
    assert error.value.ai_cost == pytest.approx(COST_PER_CALL * len(prompts))


@pytest.mark.asyncio
async def test_copied_first_line_does_not_count_as_a_parsed_chunk(service, monkeypatch):
    headerless = CONTENT.partition("\n")[2]

    async def only_first_line(prompt: str, pydantic_model):
        return _response(_parse_rows(_file_content(prompt).splitlines()[0]))

    monkeypatch.setattr(module, "invoke_bedrock", only_first_line)

    with pytest.raises(AffiliationAnalysisError):
        await service.parse_affiliations(headerless)


@pytest.mark.asyncio
async def test_whitespace_only_file_returns_no_entries(service, monkeypatch):
    prompts: list[str] = []
    monkeypatch.setattr(module, "invoke_bedrock", _fake_bedrock(prompts))

    entries, _ = await service.parse_affiliations("\n" * (AffiliationService.MAX_CHUNK_SIZE + 1))

    assert entries == []
    assert prompts == []


@pytest.mark.asyncio
async def test_file_without_mappings_returns_no_entries(service, monkeypatch):
    async def not_found(prompt: str, pydantic_model):
        return _response([])

    monkeypatch.setattr(module, "invoke_bedrock", not_found)

    entries, _ = await service.parse_affiliations(CONTENT)

    assert entries == []
