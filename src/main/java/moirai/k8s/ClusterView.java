package moirai.k8s;

import moirai.model.ClusterCapacity;
import moirai.model.ManagedWorkload;
import moirai.model.Placement;
import moirai.model.TenantQuota;

import java.util.List;
import java.util.Optional;

public interface ClusterView {
    boolean namespaceExists(String namespace);

    Optional<TenantQuota> quota(String namespace);

    List<TenantQuota> tenants();

    ClusterCapacity capacity();

    Placement placement(int defaultReplicas);

    int schedulableReplicas();

    List<ManagedWorkload> listManagedWorkloads();
}
