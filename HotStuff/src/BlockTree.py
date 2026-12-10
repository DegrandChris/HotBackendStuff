
## TODO: Support getting missing tree parts from other replicas (i.e. syncing)

class BlockTree:
    """
    Stores the local tree of proposed commands.
    """

    def __init__(self, genesis):

        self.nodes = {}

        self.genesis = genesis

        self.add_node(genesis)

    def add_node(self, node):

        if node.parent is not None:
            if node.parent.id not in self.nodes:
                raise ValueError("Parent node is not in the tree")

        self.nodes[node.id] = node

    def get_node(self, node_id):

        return self.nodes.get(node_id)

    def contains(self, node):

        return node.id in self.nodes

    def extends(self, node, ancestor):

        if not self.contains(node):
            return False

        if not self.contains(ancestor):
            return False

        return node.extends(ancestor)

    def get_genesis(self):

        return self.genesis