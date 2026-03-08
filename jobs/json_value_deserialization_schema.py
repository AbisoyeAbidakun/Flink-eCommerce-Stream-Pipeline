import json
from pyflink.common.serialization import DeserializationSchema
from pyflink.common.typeinfo import Types
from Dto.dto_transformation import Transaction


class JSONValueDeserializationSchema(DeserializationSchema):

    def open(self, context):
        # Equivalent to Java open() lifecycle method
        pass

    def deserialize(self, message: bytes) -> Transaction:
        """
        Convert incoming JSON bytes into a Transaction object
        """
        data = json.loads(message.decode("utf-8"))
        return Transaction(**data)

    def is_end_of_stream(self, next_element: Transaction) -> bool:
        """
        Determines if the stream should terminate.
        Always returns False for unbounded Kafka streams.
        """
        return False

    def get_produced_type(self):
        """
        Defines the output type of this deserializer.
        """
        return Types.GENERIC(Transaction)
