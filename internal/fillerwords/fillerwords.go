// Package fillerwords is the random-word filler cmd/loadgen puts in its
// messages, shared with cmd/soakseg (#141) so a prebuilt soak segment
// holds the same kind of text the seal's per-KiB cost was fitted on.
package fillerwords

import "math/rand/v2"

// Bits is the random bits one word index takes; Count, the vocabulary's
// size, is a power of two so an index is a fixed number of bits.
const (
	Bits  = 12
	Count = 1 << Bits
)

// alphabet is what the words are drawn from; its last byte, the space,
// is left out of words.
const alphabet = "abcdefghijklmnopqrstuvwxyz "

// Vocabulary draws Count words of 2-10 letters from r. Picking from a
// fixed vocabulary, as log messages reuse their words, makes the fillers
// compress more like real text, where random letters would barely
// compress at all.
func Vocabulary(r *rand.Rand) [][]byte {
	words := make([][]byte, Count)
	for i := range words {
		w := make([]byte, 2+r.IntN(9))
		for j := range w {
			w[j] = alphabet[r.IntN(len(alphabet)-1)]
		}
		words[i] = w
	}
	return words
}

// Writer is what Write writes to; *bytes.Buffer is one.
type Writer interface {
	Write(p []byte) (int, error)
	WriteByte(c byte) error
}

// Write writes exactly n bytes of words from words, picked with r and
// separated by spaces, to w.
func Write(w Writer, words [][]byte, r *rand.Rand, n int) {
	var bits uint64
	left := 0
	for n > 0 {
		if left < Bits {
			bits, left = r.Uint64(), 64
		}
		word := words[bits&(Count-1)]
		bits >>= Bits
		left -= Bits
		if len(word) >= n {
			_, _ = w.Write(word[:n])
			return
		}
		_, _ = w.Write(word)
		_ = w.WriteByte(' ')
		n -= len(word) + 1
	}
}
