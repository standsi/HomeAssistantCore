"""Test the Azure Storage Queue config flow."""

from threading import get_ident
from unittest.mock import AsyncMock, MagicMock, call, patch

from azure.core.exceptions import (
    ClientAuthenticationError,
    HttpResponseError,
    ResourceNotFoundError,
    ServiceRequestError,
)
from azure.storage.queue.aio import QueueClient
import pytest

from homeassistant import config_entries
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType

from .conftest import MOCK_CONFIG

from tests.common import MockConfigEntry

pytestmark = pytest.mark.usefixtures("enable_custom_integrations")


async def test_reauth_client_construction_off_event_loop(
    hass: HomeAssistant, azure_queue_server: tuple[str, list[str]]
) -> None:
    """Test reauthentication creates and uses the Azure client asynchronously."""
    connstring, requests = azure_queue_server
    entry = MockConfigEntry(domain="azure_storage_queue", data=MOCK_CONFIG)
    entry.add_to_hass(hass)
    result = await entry.start_reauth_flow(hass)
    loop_thread = get_ident()
    creation_threads: list[int] = []
    create_client = QueueClient.from_connection_string

    def create_on_thread(*, conn_str: str, queue_name: str) -> QueueClient:
        creation_threads.append(get_ident())
        return create_client(conn_str=conn_str, queue_name=queue_name)

    with (
        patch.object(QueueClient, "from_connection_string", new=create_on_thread),
        patch.object(hass.config_entries, "async_reload", return_value=True),
    ):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"connstring": connstring}
        )
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reauth_successful"
    assert len(creation_threads) == 1
    assert creation_threads[0] != loop_thread
    assert requests == ["/messages?comp=metadata"]


async def test_form(hass: HomeAssistant, mock_queue_client: MagicMock) -> None:
    """Test the user form and successful entry creation."""
    from custom_components.azure_storage_queue.const import DOMAIN  # noqa: PLC0415

    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": config_entries.SOURCE_USER}
    )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "user"
    assert result["errors"] == {}

    with patch(
        "custom_components.azure_storage_queue.config_flow.QueueClient.from_connection_string",
        return_value=mock_queue_client,
    ):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], MOCK_CONFIG
        )

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert result["title"] == "test: messages"
    assert result["data"] == MOCK_CONFIG


async def test_form_no_queue_configured(hass: HomeAssistant) -> None:
    """Test the form is rejected when neither queue name is set."""
    from custom_components.azure_storage_queue.const import DOMAIN  # noqa: PLC0415

    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": config_entries.SOURCE_USER}
    )

    data = {key: value for key, value in MOCK_CONFIG.items() if key != "queuename"}
    result = await hass.config_entries.flow.async_configure(result["flow_id"], data)

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "no_queue_configured"}


async def test_form_combined_send_receive_title(
    hass: HomeAssistant, mock_queue_client: MagicMock
) -> None:
    """Test combined send+receive entries include both queues in title."""
    from custom_components.azure_storage_queue.const import DOMAIN  # noqa: PLC0415

    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": config_entries.SOURCE_USER}
    )

    data = {**MOCK_CONFIG, "send_queuename": "outbox"}
    with patch(
        "custom_components.azure_storage_queue.config_flow.QueueClient.from_connection_string",
        return_value=mock_queue_client,
    ):
        result = await hass.config_entries.flow.async_configure(result["flow_id"], data)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert result["title"] == "test: outbox / messages"
    assert result["data"] == data


async def test_form_same_queue_name(hass: HomeAssistant) -> None:
    """Test the form is rejected when receive and send queue names match."""
    from custom_components.azure_storage_queue.const import DOMAIN  # noqa: PLC0415

    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": config_entries.SOURCE_USER}
    )

    data = {**MOCK_CONFIG, "send_queuename": MOCK_CONFIG["queuename"]}
    result = await hass.config_entries.flow.async_configure(result["flow_id"], data)

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "same_queue_name"}


async def test_form_duplicate_receive_queue(hass: HomeAssistant) -> None:
    """Test the form is rejected when receive queue already exists for account."""
    from custom_components.azure_storage_queue.const import DOMAIN  # noqa: PLC0415

    existing_entry = MockConfigEntry(domain=DOMAIN, data=MOCK_CONFIG)
    existing_entry.add_to_hass(hass)

    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": config_entries.SOURCE_USER}
    )

    result = await hass.config_entries.flow.async_configure(
        result["flow_id"], {**MOCK_CONFIG, "send_queuename": "outbox"}
    )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "duplicate_receive_queue"}


@pytest.mark.parametrize(
    ("exception", "error"),
    [
        pytest.param(ClientAuthenticationError(), "invalid_auth", id="auth"),
        pytest.param(ResourceNotFoundError(), "queue_not_found", id="missing_queue"),
        pytest.param(ServiceRequestError("offline"), "cannot_connect", id="network"),
    ],
)
async def test_user_form_azure_error(
    hass: HomeAssistant, exception: Exception, error: str
) -> None:
    """Test Azure errors keep the user on the setup form."""
    result = await hass.config_entries.flow.async_init(
        "azure_storage_queue", context={"source": config_entries.SOURCE_USER}
    )
    client = MagicMock()
    client.get_queue_properties = AsyncMock(side_effect=exception)
    client.close = AsyncMock()
    with patch(
        "custom_components.azure_storage_queue.config_flow.QueueClient.from_connection_string",
        return_value=client,
    ):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], MOCK_CONFIG
        )
    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": error}
    assert not hass.config_entries.async_entries("azure_storage_queue")
    client.close.assert_awaited_once()


async def test_user_form_malformed_connection(hass: HomeAssistant) -> None:
    """Test malformed credentials can be corrected before an entry is created."""
    result = await hass.config_entries.flow.async_init(
        "azure_storage_queue", context={"source": config_entries.SOURCE_USER}
    )
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"], {**MOCK_CONFIG, "connstring": "garbage"}
    )
    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "invalid_auth"}
    assert not hass.config_entries.async_entries("azure_storage_queue")


async def test_reconfigure_queue(
    hass: HomeAssistant, mock_queue_client: MagicMock
) -> None:
    """Test an existing entry can correct a queue without changing its identity."""
    entry = MockConfigEntry(domain="azure_storage_queue", data=MOCK_CONFIG)
    entry.add_to_hass(hass)
    result = await entry.start_reconfigure_flow(hass)
    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "reconfigure"

    mock_queue_client.get_queue_properties.side_effect = [ResourceNotFoundError(), None]
    with (
        patch(
            "custom_components.azure_storage_queue.config_flow.QueueClient.from_connection_string",
            return_value=mock_queue_client,
        ),
        patch.object(hass.config_entries, "async_reload", return_value=True),
    ):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"queuename": "still-missing"}
        )
        assert result["type"] is FlowResultType.FORM
        assert result["errors"] == {"base": "queue_not_found"}
        assert entry.data == MOCK_CONFIG
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"queuename": "corrected"}
        )
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert entry.data == {**MOCK_CONFIG, "queuename": "corrected"}


async def test_setup_malformed_connection_starts_reauth(
    hass: HomeAssistant, mock_config_entry: MockConfigEntry
) -> None:
    """Test malformed credentials on an existing entry start reauthentication."""
    hass.config_entries.async_update_entry(
        mock_config_entry, data={**MOCK_CONFIG, "connstring": "garbage"}
    )
    assert not await hass.config_entries.async_setup(mock_config_entry.entry_id)
    await hass.async_block_till_done()
    flows = hass.config_entries.flow.async_progress_by_handler("azure_storage_queue")
    assert len(flows) == 1
    assert flows[0]["step_id"] == "reauth_confirm"


async def test_missing_queue_setup_can_be_reconfigured(
    hass: HomeAssistant,
    mock_config_entry: MockConfigEntry,
    mock_queue_client: MagicMock,
) -> None:
    """Test a failed entry can be corrected and loaded without being recreated."""
    mock_queue_client.get_queue_properties.side_effect = [
        ResourceNotFoundError(),
        None,
        None,
    ]
    assert not await hass.config_entries.async_setup(mock_config_entry.entry_id)
    result = await mock_config_entry.start_reconfigure_flow(hass)
    with patch(
        "custom_components.azure_storage_queue.config_flow.QueueClient.from_connection_string",
        return_value=mock_queue_client,
    ):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"queuename": "corrected"}
        )
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert mock_config_entry.data == {**MOCK_CONFIG, "queuename": "corrected"}
    assert mock_config_entry.state is config_entries.ConfigEntryState.LOADED


async def test_reconfigure_duplicate_receive_queue(hass: HomeAssistant) -> None:
    """Test reconfiguration cannot duplicate another entry's receive queue."""
    entry = MockConfigEntry(domain="azure_storage_queue", data=MOCK_CONFIG)
    entry.add_to_hass(hass)
    other_entry = MockConfigEntry(
        domain="azure_storage_queue",
        data={**MOCK_CONFIG, "queuename": "other"},
    )
    other_entry.add_to_hass(hass)
    result = await entry.start_reconfigure_flow(hass)
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"], {"queuename": "other"}
    )
    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "duplicate_receive_queue"}
    assert entry.data == MOCK_CONFIG


@pytest.mark.parametrize(
    ("entry_data", "queues"),
    [
        pytest.param(MOCK_CONFIG, ["messages"], id="receive"),
        pytest.param(
            {key: value for key, value in MOCK_CONFIG.items() if key != "queuename"}
            | {"send_queuename": "outbox"},
            ["outbox"],
            id="send",
        ),
        pytest.param(
            {**MOCK_CONFIG, "send_queuename": "outbox"},
            ["messages", "outbox"],
            id="both",
        ),
    ],
)
async def test_reauth_success(
    hass: HomeAssistant, entry_data: dict[str, str], queues: list[str]
) -> None:
    """Test reauthentication validates each queue and reloads the same entry."""
    entry = MockConfigEntry(domain="azure_storage_queue", data=entry_data)
    entry.add_to_hass(hass)
    result = await entry.start_reauth_flow(hass)
    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "reauth_confirm"

    client = MagicMock()
    client.get_queue_properties = AsyncMock()
    client.close = AsyncMock()
    with (
        patch(
            "custom_components.azure_storage_queue.config_flow.QueueClient.from_connection_string",
            return_value=client,
        ) as create_client,
        patch(
            "custom_components.azure_storage_queue.async_setup_entry",
            return_value=True,
        ) as setup_entry,
    ):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"connstring": "new-credentials"}
        )
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reauth_successful"
    assert entry.data == {**entry_data, "connstring": "new-credentials"}
    assert create_client.call_args_list == [
        call(conn_str="new-credentials", queue_name=queue) for queue in queues
    ]
    assert client.get_queue_properties.await_count == len(queues)
    assert client.close.await_count == len(queues)
    setup_entry.assert_called_once()


@pytest.mark.parametrize(
    ("exception", "error"),
    [
        pytest.param(ClientAuthenticationError(), "invalid_auth", id="auth"),
        pytest.param(ResourceNotFoundError(), "queue_not_found", id="missing_queue"),
        pytest.param(HttpResponseError(), "cannot_connect", id="http"),
        pytest.param(ServiceRequestError("offline"), "cannot_connect", id="network"),
        pytest.param(TimeoutError(), "cannot_connect", id="timeout"),
    ],
)
async def test_reauth_validation_error(
    hass: HomeAssistant, exception: Exception, error: str
) -> None:
    """Test failed validation keeps the original entry and closes the client."""
    entry = MockConfigEntry(domain="azure_storage_queue", data=MOCK_CONFIG)
    entry.add_to_hass(hass)
    result = await entry.start_reauth_flow(hass)
    client = MagicMock()
    client.get_queue_properties = AsyncMock(side_effect=exception)
    client.close = AsyncMock()

    with patch(
        "custom_components.azure_storage_queue.config_flow.QueueClient.from_connection_string",
        return_value=client,
    ):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"connstring": "bad-credentials"}
        )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": error}
    assert entry.data == MOCK_CONFIG
    client.close.assert_awaited_once()


async def test_reauth_malformed_connection_string(hass: HomeAssistant) -> None:
    """Test malformed connection strings are rejected without changing the entry."""
    entry = MockConfigEntry(domain="azure_storage_queue", data=MOCK_CONFIG)
    entry.add_to_hass(hass)
    result = await entry.start_reauth_flow(hass)
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"], {"connstring": "malformed"}
    )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "invalid_auth"}
    assert entry.data == MOCK_CONFIG


async def test_reauth_second_queue_fails(hass: HomeAssistant) -> None:
    """Test credentials must work for both configured queues."""
    data = {**MOCK_CONFIG, "send_queuename": "outbox"}
    entry = MockConfigEntry(domain="azure_storage_queue", data=data)
    entry.add_to_hass(hass)
    result = await entry.start_reauth_flow(hass)
    client = MagicMock()
    client.get_queue_properties = AsyncMock(
        side_effect=[None, ClientAuthenticationError()]
    )
    client.close = AsyncMock()

    with patch(
        "custom_components.azure_storage_queue.config_flow.QueueClient.from_connection_string",
        return_value=client,
    ):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"connstring": "bad-credentials"}
        )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "invalid_auth"}
    assert entry.data == data
    assert client.close.await_count == 2


async def test_reauth_without_queue(hass: HomeAssistant) -> None:
    """Test credentials cannot be validated when no queue is configured."""
    data = {key: value for key, value in MOCK_CONFIG.items() if key != "queuename"}
    entry = MockConfigEntry(domain="azure_storage_queue", data=data)
    entry.add_to_hass(hass)
    result = await entry.start_reauth_flow(hass)
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"], {"connstring": "new-credentials"}
    )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "no_queue_configured"}
    assert entry.data == data


async def test_setup_auth_failure_starts_reauth(
    hass: HomeAssistant,
    mock_config_entry: MockConfigEntry,
    mock_queue_client: MagicMock,
) -> None:
    """Test a setup authentication failure can be repaired through reauthentication."""
    mock_queue_client.get_queue_properties.side_effect = [
        ClientAuthenticationError(),
        None,
        None,
    ]
    assert not await hass.config_entries.async_setup(mock_config_entry.entry_id)
    await hass.async_block_till_done()

    flows = hass.config_entries.flow.async_progress_by_handler("azure_storage_queue")
    assert len(flows) == 1
    assert flows[0]["step_id"] == "reauth_confirm"

    with patch(
        "custom_components.azure_storage_queue.config_flow.QueueClient.from_connection_string",
        return_value=mock_queue_client,
    ):
        result = await hass.config_entries.flow.async_configure(
            flows[0]["flow_id"], {"connstring": "new-credentials"}
        )
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reauth_successful"
    assert mock_config_entry.data == {**MOCK_CONFIG, "connstring": "new-credentials"}
    assert mock_config_entry.state is config_entries.ConfigEntryState.LOADED
