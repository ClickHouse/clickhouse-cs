using System.Collections.Generic;
using System.Linq;

namespace ClickHouse.Driver.Types.Grammar;

public static class Parser
{
    public static SyntaxTreeNode Parse(string input)
    {
        var tokens = Tokenizer.GetTokens(input).ToList();
        var stack = new Stack<SyntaxTreeNode>();
        SyntaxTreeNode current = null;
        var previousWasClose = false;

        foreach (var token in tokens)
        {
            // Whitespace between ")" and ",", ")" or the end of the input leaves an empty
            // token after trimming. The server ignores this whitespace, so skip the token
            // instead of creating an empty node (which fails with "Unknown type"). Other
            // whitespace positions keep their existing behaviour.
            if (token.Length == 0 && previousWasClose)
            {
                continue;
            }

            previousWasClose = token == ")";
            switch (token)
            {
                case "(":
                    // The parameter list is a new scope; keeping the parent node in current
                    // would make an empty list add the parent to its own child nodes
                    stack.Push(current);
                    current = null;
                    break;
                case ",":
                    AddParsedNode(stack, ref current);
                    break;
                case ")":
                    AddParsedNode(stack, ref current);
                    current = stack.Pop();
                    break;
                default:
                    current = new SyntaxTreeNode { Value = token };
                    break;
            }
        }
        return current;
    }

    private static void AddParsedNode(Stack<SyntaxTreeNode> stack, ref SyntaxTreeNode current)
    {
        if (current != null)
        {
            stack.Peek().ChildNodes.Add(current);
            current = null;
        }
    }
}
