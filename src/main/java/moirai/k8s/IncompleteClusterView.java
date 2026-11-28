package moirai.k8s;

import moirai.model.ClusterCapacity;
import moirai.model.ManagedWorkload;
import moirai.model.Placement;
import moirai.model.TenantQuota;

import java.util.List;
import java.util.Optional;

public final class IncompleteClusterView implements ClusterView {
    static final String MESSAGE = "Reading quota, nodes, and workloads is not implemented in this slice";

    @Override
    public boolean namespaceExists(String namespace) {
        throw new UnsupportedOperationException(MESSAGE);
    }

    @Override
    public Optional<TenantQuota> quota(String namespace) {
        throw new UnsupportedOperationException(MESSAGE);
    }

    @Override
    public List<TenantQuota> tenants() {
        throw new UnsupportedOperationException(MESSAGE);
    }

    @Override
    public ClusterCapacity capacity() {
        throw new UnsupportedOperationException(MESSAGE);
    }

    @Override
    public Placement placement(int defaultReplicas) {
        throw new UnsupportedOperationException(MESSAGE);
    }

    @Override
    public int schedulableReplicas() {
        throw new UnsupportedOperationException(MESSAGE);
    }

    @Override
    public List<ManagedWorkload> listManagedWorkloads() {
        throw new UnsupportedOperationException(MESSAGE);
    }
}
