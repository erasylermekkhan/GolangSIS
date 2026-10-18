package task_test

import (
	"errors"
	"testing"

	"golangsis/internal/task"
)

func TestTextAnalyzerProcess(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  task.Result
	}{
		{
			name:  "simple sentence",
			input: "Hello Go world",
			want: task.Result{
				Words: 3, UniqueWords: 3, Characters: 14, Lines: 1,
				LongestWord: "hello", MostFrequentWord: "go", MostFrequentCount: 1,
			},
		},
		{
			name:  "case and punctuation are ignored",
			input: "Go go GO, go!",
			want: task.Result{
				Words: 4, UniqueWords: 1, Characters: 13, Lines: 1,
				LongestWord: "go", MostFrequentWord: "go", MostFrequentCount: 4,
			},
		},
		{
			name:  "multiple lines",
			input: "one two\nthree\nfour five six",
			want: task.Result{
				Words: 6, UniqueWords: 6, Characters: 27, Lines: 3,
				LongestWord: "three", MostFrequentWord: "five", MostFrequentCount: 1,
			},
		},
		{
			name:  "unicode counts runes, not bytes",
			input: "Привет мир",
			want: task.Result{
				Words: 2, UniqueWords: 2, Characters: 10, Lines: 1,
				LongestWord: "привет", MostFrequentWord: "мир", MostFrequentCount: 1,
			},
		},
		{
			name:  "punctuation-only tokens are not words",
			input: "a - b ... c",
			want: task.Result{
				Words: 3, UniqueWords: 3, Characters: 11, Lines: 1,
				LongestWord: "a", MostFrequentWord: "a", MostFrequentCount: 1,
			},
		},
	}

	analyzer := task.TextAnalyzer{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := analyzer.Process(tt.input)
			if err != nil {
				t.Fatalf("Process() error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("Process() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestTextAnalyzerRejectsInvalidInput(t *testing.T) {
	_, err := task.TextAnalyzer{}.Process("   ")
	if !errors.Is(err, task.ErrEmptyInput) {
		t.Fatalf("Process() error = %v, want ErrEmptyInput", err)
	}
}
