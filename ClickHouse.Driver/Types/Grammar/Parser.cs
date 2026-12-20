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
        var afterComma = false;

        foreach (var token in tokens)
        {
            // Whitespace after ")" or after "," leaves an empty token after trimming. The
            // server ignores this whitespace (and accepts a trailing comma before ")"), so
            // skip the empty token instead of creating an empty node (which fails with
            // "Unknown type"). A missing element around a comma (",,", "(,") still throws:
            // the empty token is only skipped right after a comma, and a comma right after
            // another comma is rejected below.
            if (token.Length == 0 && (afterComma || previousWasClose))
            {
                continue;
            }

            if (token == "," && afterComma)
            {
                throw new FormatException($"Malformed type name '{input}': expected a type name before ','.");
            }

            if (token == "," && current == null)
            {
                throw new FormatException($"Malformed type name '{input}': expected a type name before ','.");
            }

            afterComma = token == ",";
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
