using System;
using System.Collections.Generic;
using System.Text;

namespace ClickHouse.Driver.Types.Grammar;

public class SyntaxTreeNode
{
    public string Value { get; set; }

    public IList<SyntaxTreeNode> ChildNodes { get; } = new List<SyntaxTreeNode>();

    internal bool HasArgumentList { get; set; }

    public SyntaxTreeNode SingleChild => ChildNodes.Count == 1 ? ChildNodes[0] : throw new ArgumentOutOfRangeException();

    public override string ToString()
    {
        var builder = new StringBuilder();
        builder.Append(Value);
        if (ChildNodes.Count > 0 || HasArgumentList)
        {
            builder.Append('(');
            builder.Append(string.Join(", ", ChildNodes));
            builder.Append(')');
        }
        return builder.ToString();
    }
}
