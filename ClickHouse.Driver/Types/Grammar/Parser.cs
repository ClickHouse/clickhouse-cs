using System;
using System.Collections.Generic;
using System.Linq;

namespace ClickHouse.Driver.Types.Grammar;

public static class Parser
{
    /// <summary>
    /// Parses a ClickHouse type name into its syntax tree.
    /// </summary>
    /// <param name="input">The type name (e.g. <c>Array(Nullable(String))</c>).</param>
    /// <returns>The root of the parsed type tree.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="input"/> is null.</exception>
    /// <exception cref="FormatException">
    /// The type name is empty, has unbalanced parentheses, or has a separator outside an argument list.
    /// The server rejects these names as a syntax error, so the client must reject them too instead of
    /// reading them as a different type or failing with an internal exception.
    /// </exception>
    public static SyntaxTreeNode Parse(string input)
    {
        ArgumentNullException.ThrowIfNull(input);

        var tokens = Tokenizer.GetTokens(input).ToList();
        var stack = new Stack<SyntaxTreeNode>();
        SyntaxTreeNode current = null;

        foreach (var token in tokens)
        {
            switch (token)
            {
                case "(":
                    // The parameter list is a new scope; keeping the parent node in current
                    // would make an empty list add the parent to its own child nodes
                    stack.Push(current);
                    current = null;
                    break;
                case ",":
                    AddParsedNode(stack, ref current, input);
                    break;
                case ")":
                    if (stack.Count == 0)
                    {
                        throw new FormatException($"Malformed type name '{input}': ')' has no matching '('.");
                    }

                    AddParsedNode(stack, ref current, input);
                    current = stack.Pop();
                    break;
                default:
                    if (token.Length == 0)
                    {
                        throw new FormatException($"Malformed type name '{input}': expected a type name.");
                    }

                    current = new SyntaxTreeNode { Value = token };
                    break;
            }
        }
        if (stack.Count > 0)
        {
            throw new FormatException($"Malformed type name '{input}': '(' is never closed.");
        }

        if (current == null)
        {
            throw new FormatException($"Malformed type name '{input}': expected a type name.");
        }

        return current;
    }

    private static void AddParsedNode(Stack<SyntaxTreeNode> stack, ref SyntaxTreeNode current, string input)
    {
        if (stack.Count == 0)
        {
            throw new FormatException($"Malformed type name '{input}': ',' or ')' outside an argument list.");
        }

        if (current != null)
        {
            var parent = stack.Peek();
            if (parent == null)
            {
                throw new FormatException($"Malformed type name '{input}': expected a type name before '('.");
            }

            parent.ChildNodes.Add(current);
            current = null;
        }
    }
}
