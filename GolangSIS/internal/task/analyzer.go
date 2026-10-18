package task

import (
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

// TextAnalyzer is the Processor for this project: it calculates text statistics.
type TextAnalyzer struct{}

// Process analyzes the text and returns statistics about it.
func (TextAnalyzer) Process(input string) (Result, error) {
	if err := ValidateInput(input); err != nil {
		return Result{}, err
	}

	res := Result{
		Characters: utf8.RuneCountInString(input),
		Lines:      strings.Count(strings.TrimSpace(input), "\n") + 1,
	}

	freq := make(map[string]int)
	longestLen := 0

	for _, token := range strings.Fields(input) {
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
