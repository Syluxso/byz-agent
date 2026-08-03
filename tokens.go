package main

// EstimateTokens is a shared chars/4 heuristic (same as byz-chat).
func EstimateTokens(text string) int {
	n := len(text)
	if n == 0 {
		return 0
	}
	est := (n + 3) / 4
	if est < 1 {
		return 1
	}
	return est
}
