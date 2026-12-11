"""
    Implements the Node class
"""

import hashlib
import json

from .Command import Command

class Node:
    """
    Represents a node in the HotStuff block tree.

    Attributes:
        id: Unique identifier of the node.
        parent: Parent Node (None for genesis).
        command: Command contained in this node.
    """

    def __init__(self, command=None, parent=None, node_id=None):

        if not isinstance(command, Command) and not command is None:
            raise TypeError(f"command has type {type(command)}")

        self.parent = parent

        self.command = command

        self.id = node_id if node_id is not None else self._calculate_id()

    def _calculate_id(self):
        """
        Calculates a deterministic hash based on the parent and commands.
        """

        parent_id = self.parent.id if self.parent else None

        command_data = None

        if self.command is not None:
            command_data = {
                "client_id": self.command.client_id,
                "request_id": self.command.request_id,
                "operation": self.command.operation
            }

        content = {
            "parent": parent_id,
            "command": command_data
        }

        encoded = json.dumps(
            content,
            sort_keys=True,
            separators=(",", ":")
        ).encode()

        return hashlib.sha256(encoded).hexdigest()

    def extends(self, other):
        """
        Returns True if this node is a descendant of other.

        A node is considered to extend itself.
        """

        current = self

        while current is not None:
            if current.id == other.id:
                return True

            current = current.parent

        return False

    def get_height(self):
        """
        Returns the height of this node.
        Genesis has height 0.
        Useful for debugging
        """

        height = 0
        current = self

        while current.parent is not None:
            height += 1
            current = current.parent

        return height

    def __repr__(self):
        return f"Node(id={self.id[:8]}, height={self.get_height()})"

    def __eq__(self, value):
        if not isinstance(value, Node):
            return False

        return self.id == value.id and self.parent == value.parent and self.command == value.command
