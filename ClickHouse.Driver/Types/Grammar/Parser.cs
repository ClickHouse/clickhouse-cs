using System;
using System.Collections.Generic;
using System.Linq;
using ClickHouse.Driver.Utility;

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
        var previousWasClose = false;
        var afterComma = false;

        for (var tokenIndex = 0; tokenIndex < tokens.Count; tokenIndex++)
        {
            var token = tokens[tokenIndex];

            // The tokenizer emits an empty token for whitespace between delimiters.
            // Whitespace inside a parameter list is not a type; each type's Parse
            // decides whether an empty argument list or a trailing comma is valid.
            if (token.Length == 0)
            {
                if (previousWasClose)
                {
                    continue;
                }

                if (stack.Count > 0)
                {
                    continue;
                }

                throw new FormatException($"Malformed type name '{input}': expected a type name.");
            }

            if (token == "," && (afterComma || current == null))
            {
                if (stack.Count == 0)
                {
                    throw new FormatException($"Malformed type name '{input}': ',' or ')' outside an argument list.");
                }

                throw new ArgumentException($"Malformed type name '{input}': expected a type name before ','.");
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
                    AddParsedNode(stack, ref current, input);
                    break;
                case ")":
                    if (stack.Count == 0)
                    {
                        throw new FormatException($"Malformed type name '{input}': ')' has no matching '('.");
                    }

                    AddParsedNode(stack, ref current, input);
                    current = stack.Pop();
                    if (current == null)
                    {
                        throw new FormatException($"Malformed type name '{input}': expected a type name before '('.");
                    }

                    ValidateParameterList(current, input);
                    break;
                default:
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

    private static void ValidateParameterList(SyntaxTreeNode node, string input)
    {
        if (node == null)
        {
            return;
        }

        var typeName = GetTypeName(node.Value);
        switch (typeName)
        {
            case "Array":
            case "Nullable":
            case "LowCardinality":
            case "FixedString":
                if (node.ChildNodes.Count != 1)
                {
                    throw new ArgumentException($"Malformed type name '{input}': {typeName} requires one argument.");
                }

                break;
            case "Map":
                if (node.ChildNodes.Count != 2)
                {
                    throw new ArgumentException($"Malformed type name '{input}': {typeName} requires two arguments.");
                }

                break;
            case "Enum":
            case "Enum8":
            case "Enum16":
                if (node.ChildNodes.Count == 0)
                {
                    throw new ArgumentException($"Malformed type name '{input}': {typeName} requires at least one argument.");
                }

                break;
        }
    }

    private static string GetTypeName(string value)
    {
        var separator = value.IndexOfNameTypeSeparator();
        return separator > 0 ? value.Substring(separator + 1).Trim() : value.Trim();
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
