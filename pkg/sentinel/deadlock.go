package sentinel

import "sort"

// DetectDeadlocks runs Tarjan's Strongly Connected Components (SCC) algorithm in O(V+E)
// over the Wait-For adjacency list and returns all circular dependency cycles.
// An SCC represents a deadlock if it contains >= 2 agents, or 1 agent with a self-wait edge.
func DetectDeadlocks(adj map[string][]string) [][]string {
	if len(adj) == 0 {
		return nil
	}

	// Collect and sort all vertices for deterministic traversal.
	vertexSet := make(map[string]struct{}, len(adj))
	for u, neighbors := range adj {
		vertexSet[u] = struct{}{}
		for _, v := range neighbors {
			vertexSet[v] = struct{}{}
		}
	}
	vertices := make([]string, 0, len(vertexSet))
	for v := range vertexSet {
		vertices = append(vertices, v)
	}
	sort.Strings(vertices)

	index := 0
	indices := make(map[string]int, len(vertices))
	lowlink := make(map[string]int, len(vertices))
	onStack := make(map[string]bool, len(vertices))
	visited := make(map[string]bool, len(vertices))
	var stack []string
	var cycles [][]string

	var strongConnect func(v string)
	strongConnect = func(v string) {
		indices[v] = index
		lowlink[v] = index
		visited[v] = true
		index++
		stack = append(stack, v)
		onStack[v] = true

		for _, w := range adj[v] {
			if !visited[w] {
				strongConnect(w)
				if lowlink[w] < lowlink[v] {
					lowlink[v] = lowlink[w]
				}
			} else if onStack[w] {
				if indices[w] < lowlink[v] {
					lowlink[v] = indices[w]
				}
			}
		}

		if lowlink[v] == indices[v] {
			var scc []string
			for {
				w := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				onStack[w] = false
				scc = append(scc, w)
				if w == v {
					break
				}
			}
			if len(scc) >= 2 || (len(scc) == 1 && hasSelfLoop(adj, scc[0])) {
				sort.Strings(scc)
				cycles = append(cycles, scc)
			}
		}
	}

	for _, v := range vertices {
		if !visited[v] {
			strongConnect(v)
		}
	}

	sort.Slice(cycles, func(i, j int) bool {
		return cycles[i][0] < cycles[j][0]
	})
	return cycles
}

func hasSelfLoop(adj map[string][]string, node string) bool {
	for _, neighbor := range adj[node] {
		if neighbor == node {
			return true
		}
	}
	return false
}
