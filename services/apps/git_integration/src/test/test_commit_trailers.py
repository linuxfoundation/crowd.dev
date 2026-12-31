import pytest

from crowdgit.services.commit.commit_service import CommitService

PERSON = {"name": "Ada Lovelace", "email": "ada@example.com"}


@pytest.mark.parametrize(
    "line",
    [
        "Acked-by: Ada Lovelace <ada@example.com>",
        "Acked-by: Ada Lovelace <ada@example.com> # for the DT bindings",
        "Acked-by: Ada Lovelace <ada@example.com>  #v5",
        "Acked-by: Ada Lovelace <ada@example.com> (for networking)",
    ],
)
def test_trailer_is_read_with_or_without_a_note(line):
    service = CommitService(queue_service=None)

    assert service.extract_activities([line]) == [{"Reviewed-by": PERSON}]


def test_email_followed_by_prose_is_not_a_trailer():
    service = CommitService(queue_service=None)

    line = "Acked-by: Ada Lovelace <ada@example.com> said this was fine"
    assert service.extract_activities([line]) == []
