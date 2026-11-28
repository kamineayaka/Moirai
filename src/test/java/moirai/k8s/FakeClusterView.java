package moirai.k8s;

import moirai.model.ClusterCapacity;
import moirai.model.ManagedWorkload;
import moirai.model.Placement;
import moirai.model.TenantQuota;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public final class FakeClusterView implements ClusterView {
    public boolean fail;
    public final Set<String> namespaces = new LinkedHashSet<>();
    public final Map<String, TenantQuota> quotas = new LinkedHashMap<>();
    public final Set<String> failingTenants = new LinkedHashSet<>();
    public ClusterCapacity capacity = new ClusterCapacity(100, 10_000_000);
    public boolean requestFits = true;
    public boolean defaultScaleFits = true;
    public int schedulable = 100;
    public List<ManagedWorkload> workloads = List.of();

    public FakeClusterView() {
        namespaces.add("team-a");
        quotas.put("team-a", new TenantQuota("team-a", 10, 1_000_000));
    }

    @Override
    public boolean namespaceExists(String namespace) {
        if (fail) {
            throw new ClusterReadException("quota read failed");
        }
        return namespaces.contains(namespace);
    }

    @Override
    public Optional<TenantQuota> quota(String namespace) {
        if (fail || failingTenants.contains(namespace)) {
            throw new ClusterReadException("quota read failed");
        }
        return Optional.ofNullable(quotas.get(namespace));
    }

    @Override
    public List<TenantQuota> tenants() {
        if (fail) {
            throw new ClusterReadException("quota read failed");
        }
        return List.copyOf(quotas.values());
    }

    @Override
    public ClusterCapacity capacity() {
        if (fail) {
            throw new ClusterReadException("quota read failed");
        }
        return capacity;
    }

    @Override
    public Placement placement(int defaultReplicas) {
        if (fail) {
            throw new ClusterReadException("quota read failed");
        }
        return new Placement(requestFits, defaultScaleFits);
    }

    @Override
    public int schedulableReplicas() {
        if (fail) {
            throw new ClusterReadException("quota read failed");
        }
        return schedulable;
    }

    @Override
    public List<ManagedWorkload> listManagedWorkloads() {
        if (fail) {
            throw new ClusterReadException("quota read failed");
        }
        return workloads;
    }
}
