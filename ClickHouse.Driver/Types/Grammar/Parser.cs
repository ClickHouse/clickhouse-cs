using System;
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

        for (var tokenIndex = 0; tokenIndex < tokens.Count; tokenIndex++)
        {
            var token = tokens[tokenIndex];

            // Whitespace after ")" is ignored. Whitespace after "," is ignored only when
            // the comma is a trailing comma before ")". Other empty tokens are missing
            // type arguments, not whitespace between complete tokens.
            if (token.Length == 0)
            {
                var isBeforeClose = tokenIndex + 1 < tokens.Count && tokens[tokenIndex + 1] == ")";
                var isEmptyTuple = isBeforeClose
                    && current == null
                    && stack.Count > 0
                    && stack.Peek()?.Value == "Tuple";

                if (previousWasClose)
                {
                    continue;
                }

                if (isBeforeClose && (afterComma || isEmptyTuple))
                {
                    continue;
                }

                throw new ArgumentException($"Malformed type name '{input}': expected a type name.");
            }

            if (token == "," && (afterComma || current == null))
            {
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
                    AddParsedNode(stack, ref current);
                    break;
                case ")":
                    AddParsedNode(stack, ref current);
                    current = stack.Pop();
                    ValidateParameterList(current, input);
                    break;
                default:
                    current = new SyntaxTreeNode { Value = token };
                    break;
            }
        }
        return current;
    }

    private static void ValidateParameterList(SyntaxTreeNode node, string input)
    {
        if (node == null)
        {
            return;
        }

        switch (node.Value)
        {
            case "Array":
            case "Nullable":
            case "LowCardinality":
            case "FixedString":
                if (node.ChildNodes.Count != 1)
                {
                    throw new ArgumentException($"Malformed type name '{input}': {node.Value} requires one argument.");
                }

                break;
            case "Map":
                if (node.ChildNodes.Count != 2)
                {
                    throw new ArgumentException($"Malformed type name '{input}': Map requires two arguments.");
                }

                break;
            case "Enum":
            case "Enum8":
            case "Enum16":
                if (node.ChildNodes.Count == 0)
                {
                    throw new ArgumentException($"Malformed type name '{input}': {node.Value} requires at least one argument.");
                }

                break;
        }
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
