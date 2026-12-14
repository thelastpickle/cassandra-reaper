package management

// Java member                                   | Go member                                | Notes
// EndpointSnitchInfoProxy.DATACENTERS_BY_HOST    | EndpointSnitchInfo.datacentersByHost     | Never expires, as in Java. Java's cache is static; here ClusterFacade owns one instance and shares it (ClusterFacade.SnitchInfo).
// EndpointSnitchInfoProxy.create(proxy)          | (none)                                   | The proxy is an argument of each method instead.
// EndpointSnitchInfoProxy.getDataCenter()        | EndpointSnitchInfo.GetDataCenterOfProxy  | The DC of the proxy's own node (GetUntranslatedHost).
// EndpointSnitchInfoProxy.getDataCenter(host)    | EndpointSnitchInfo.GetDataCenter         | "" from the proxy is Java's null: error "CacheLoader returned null for key <host>." (Guava InvalidCacheLoadException), nothing cached. A loader error is returned wrapped (Java IllegalArgumentException(ExecutionException)).
// StorageServiceProxy.create(proxy)              | (none)                                   |
// StorageServiceProxy.getTokensByNode            | getTokensByNode                          | Groups GetTokenToEndpointMap by endpoint. Java's lists are in HashMap order; Go sorts each list numerically ascending (as strings if any token is not an integer). A nil map (endpoint states unreadable) is an error where Java throws NullPointerException.

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"
)

// EndpointSnitchInfo resolves the datacenter of a host and remembers it forever: a host's DC is
// the same whichever node answers.
//
// Java: EndpointSnitchInfoProxy
type EndpointSnitchInfo struct {
	datacentersByHost *ttlCache[string, string]
}

// NewEndpointSnitchInfo returns an EndpointSnitchInfo with an empty cache.
func NewEndpointSnitchInfo() *EndpointSnitchInfo {
	return &EndpointSnitchInfo{datacentersByHost: newTTLCache[string, string](0, nil)}
}

// GetDataCenterOfProxy returns the datacenter of the node proxy is connected to.
//
// Java: EndpointSnitchInfoProxy.getDataCenter()
func (s *EndpointSnitchInfo) GetDataCenterOfProxy(ctx context.Context, proxy CassandraManagementProxy) (string, error) {
	host, err := proxy.GetUntranslatedHost(ctx)
	if err != nil {
		return "", err
	}
	return s.GetDataCenter(ctx, proxy, host)
}

// GetDataCenter returns the datacenter of host, asking proxy on the first lookup only.
//
// Java: EndpointSnitchInfoProxy.getDataCenter(host)
func (s *EndpointSnitchInfo) GetDataCenter(ctx context.Context, proxy CassandraManagementProxy, host string) (string, error) {
	return s.datacentersByHost.get(host, func() (string, error) {
		dc, err := proxy.GetDatacenter(ctx, host)
		if err != nil {
			return "", fmt.Errorf("getting the datacenter of %s: %w", host, err)
		}
		if dc == "" {
			//lint:ignore ST1005 the text is Guava's InvalidCacheLoadException message
			return "", fmt.Errorf("CacheLoader returned null for key %s.", host)
		}
		return dc, nil
	})
}

// clear empties the cache (ClusterFacade.ClearCaches; Java never clears it).
func (s *EndpointSnitchInfo) clear() {
	s.datacentersByHost.invalidateAll()
}

var errNoTokenMap = errors.New("could not read the token to endpoint map")

// getTokensByNode returns the tokens of each endpoint, each list sorted ascending.
//
// Java: StorageServiceProxy.getTokensByNode
func getTokensByNode(ctx context.Context, proxy CassandraManagementProxy) (map[string][]string, error) {
	tokenToEndpoint := proxy.GetTokenToEndpointMap(ctx)
	if tokenToEndpoint == nil {
		return nil, errNoTokenMap
	}
	numeric := true
	values := make(map[string]*big.Int, len(tokenToEndpoint))
	byNode := map[string][]string{}
	for token, endpoint := range tokenToEndpoint {
		byNode[endpoint] = append(byNode[endpoint], token)
		if v, ok := new(big.Int).SetString(token, 10); ok {
			values[token] = v
		} else {
			numeric = false
		}
	}
	for _, tokens := range byNode {
		if numeric {
			slices.SortFunc(tokens, func(a, b string) int { return values[a].Cmp(values[b]) })
		} else {
			slices.Sort(tokens)
		}
	}
	return byNode, nil
}
