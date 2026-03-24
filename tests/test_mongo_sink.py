"""Tests for MongoDB sink idempotent write behavior."""

import pytest
from unittest.mock import MagicMock, patch
from src.storage.mongo_sink import MongoSink


class TestMongoSinkIdempotency:
    """
    Validates that the MongoDB sink correctly handles duplicate messages.
    
    The core guarantee: if the same message_uuid is written twice (e.g.,
    after a consumer restart reprocesses messages), the second write
    should be a no-op update, not a duplicate insert.
    """

    @patch("src.storage.mongo_sink.MongoClient")
    def test_upsert_uses_message_uuid_as_key(self, mock_client):
        mock_collection = MagicMock()
        mock_client.return_value.__getitem__.return_value.__getitem__.return_value = mock_collection

        sink = MongoSink(batch_size=1)
        doc = {
            "message_uuid": "uuid-123",
            "device_id": "WAS-00001",
            "metrics": {"power_watts": 1000},
        }

        sink.write(doc)

        # Verify bulk_write was called
        mock_collection.bulk_write.assert_called_once()
        operations = mock_collection.bulk_write.call_args[0][0]

        # Verify the operation is an upsert keyed on message_uuid
        assert len(operations) == 1
        op = operations[0]._doc
        assert op["q"] == {"message_uuid": "uuid-123"}
        assert op["upsert"] is True

    @patch("src.storage.mongo_sink.MongoClient")
    def test_batch_flushes_at_threshold(self, mock_client):
        mock_collection = MagicMock()
        mock_client.return_value.__getitem__.return_value.__getitem__.return_value = mock_collection

        sink = MongoSink(batch_size=3)

        # Write 2 docs: should NOT flush yet
        sink.write({"message_uuid": "a", "device_id": "X", "metrics": {}})
        sink.write({"message_uuid": "b", "device_id": "X", "metrics": {}})
        mock_collection.bulk_write.assert_not_called()

        # Write 3rd doc: should trigger flush
        sink.write({"message_uuid": "c", "device_id": "X", "metrics": {}})
        mock_collection.bulk_write.assert_called_once()

    @patch("src.storage.mongo_sink.MongoClient")
    def test_close_flushes_remaining(self, mock_client):
        mock_collection = MagicMock()
        mock_client.return_value.__getitem__.return_value.__getitem__.return_value = mock_collection

        sink = MongoSink(batch_size=100)
        sink.write({"message_uuid": "x", "device_id": "Y", "metrics": {}})
        
        mock_collection.bulk_write.assert_not_called()
        sink.close()
        mock_collection.bulk_write.assert_called_once()
