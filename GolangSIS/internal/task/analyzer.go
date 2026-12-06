package task

import (
	"context"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Processor turns the input of a task into a Result.
// Having an interface lets the Service work with any kind of processing
// and makes it easy to replace the real logic with a fake one in tests.
type Processor interface {
	Process(input string) (Result, error)
}

// ContextProcessor is an optional extension of Processor (Checkpoint 3).
// A processor that implements it can stop early when ctx is canceled or its
// deadline expires; in that case it must return ctx.Err() (or an error wrapping it).
// Service prefers ProcessContext over Process when it is available.
type ContextProcessor interface {
	Processor
	ProcessContext(ctx context.Context, input string) (Result, error)
}

// cancelCheckEvery is how many words TextAnalyzer processes between two
// checks of the context. Checking on every word would be needlessly slow.
const cancelCheckEvery = 1024

// TextAnalyzer is the Processor for this project: it calculates text statistics.
type TextAnalyzer struct{}

// Process analyzes the text and returns statistics about it.
// It is the Checkpoint 1 API and never gets canceled.
func (a TextAnalyzer) Process(input string) (Result, error) {
	return a.ProcessContext(context.Background(), input)
}

// ProcessContext analyzes the text like Process, but stops and returns ctx.Err()
// if the context is canceled or its deadline expires during the analysis.
func (TextAnalyzer) ProcessContext(ctx context.Context, input string) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if err := ValidateInput(input); err != nil {
		return Result{}, err
	}

	res := Result{
		Characters: utf8.RuneCountInString(input),
		Lines:      strings.Count(strings.TrimSpace(input), "\n") + 1,
	}

	freq := make(map[string]int)
	longestLen := 0

	for i, token := range strings.Fields(input) {
		if i%cancelCheckEvery == cancelCheckEvery-1 {
			if err := ctx.Err(); err != nil {
				return Result{}, err
			}
		}
		word := normalizeWord(token)
		if word == "" { // a token made only of punctuation, e.g. "-" or "..."
			continue
		}
		res.Words++
		freq[word]++

		if n := utf8.RuneCountInString(word); n > longestLen {
			longestLen = n
			res.LongestWord = word
		}
	}

	res.UniqueWords = len(freq)

	for word, count := range freq {
		if count > res.MostFrequentCount ||
			(count == res.MostFrequentCount && word < res.MostFrequentWord) {
			res.MostFrequentWord = word
			res.MostFrequentCount = count
		}
	}

	return res, nil
}

// normalizeWord lower-cases a token and trims punctuation around it.
func normalizeWord(token string) string {
	trimmed := strings.TrimFunc(token, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	return strings.ToLower(trimmed)
}
