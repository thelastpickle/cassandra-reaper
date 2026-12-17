package contract

import (
	"fmt"
	"strings"
)

const diffContext = 3

type diffOp struct {
	kind byte // ' ', '-', '+'
	text string
}

func splitLines(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(s, "\n"), "\n")
}

// lineDiff is an LCS line diff of a and b.
func lineDiff(a, b []string) []diffOp {
	lcs := make([][]int, len(a)+1)
	for i := range lcs {
		lcs[i] = make([]int, len(b)+1)
	}
	for i := len(a) - 1; i >= 0; i-- {
		for j := len(b) - 1; j >= 0; j-- {
			if a[i] == b[j] {
				lcs[i][j] = lcs[i+1][j+1] + 1
			} else {
				lcs[i][j] = max(lcs[i+1][j], lcs[i][j+1])
			}
		}
	}
	var ops []diffOp
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		switch {
		case i < len(a) && j < len(b) && a[i] == b[j]:
			ops = append(ops, diffOp{' ', a[i]})
			i, j = i+1, j+1
		case j < len(b) && (i == len(a) || lcs[i][j+1] > lcs[i+1][j]):
			ops = append(ops, diffOp{'+', b[j]})
			j++
		default:
			ops = append(ops, diffOp{'-', a[i]})
			i++
		}
	}
	return ops
}

// UnifiedDiff returns a unified diff of a and b with 3 lines of context, or "" if they are equal.
func UnifiedDiff(a, b, nameA, nameB string) string {
	ops := lineDiff(splitLines(a), splitLines(b))
	// Group changes into hunks: [start, end) ranges of ops.
	type hunk struct{ start, end int }
	var hunks []hunk
	for k, op := range ops {
		if op.kind == ' ' {
			continue
		}
		start, end := max(0, k-diffContext), min(len(ops), k+diffContext+1)
		if n := len(hunks); n > 0 && start <= hunks[n-1].end {
			hunks[n-1].end = end
		} else {
			hunks = append(hunks, hunk{start, end})
		}
	}
	if len(hunks) == 0 {
		return ""
	}
	var out strings.Builder
	fmt.Fprintf(&out, "--- %s\n+++ %s\n", nameA, nameB)
	lineA, lineB, pos := 1, 1, 0
	for _, h := range hunks {
		for ; pos < h.start; pos++ {
			lineA, lineB = lineA+1, lineB+1 // only context lies between hunks
		}
		var body strings.Builder
		countA, countB := 0, 0
		for _, op := range ops[h.start:h.end] {
			body.WriteByte(op.kind)
			body.WriteString(op.text)
			body.WriteByte('\n')
			if op.kind != '+' {
				countA++
			}
			if op.kind != '-' {
				countB++
			}
		}
		fmt.Fprintf(&out, "@@ -%s +%s @@\n%s", hunkRange(lineA, countA), hunkRange(lineB, countB), body.String())
		lineA, lineB, pos = lineA+countA, lineB+countB, h.end
	}
	return out.String()
}

func hunkRange(start, count int) string {
	if count == 0 {
		start--
	}
	return fmt.Sprintf("%d,%d", start, count)
}
