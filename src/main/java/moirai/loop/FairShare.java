package moirai.loop;

import moirai.k8s.ResourceFormula;

public final class FairShare {
    private FairShare() {
    }

    public static int raw(
            int requestReplicas,
            double weight,
            double sumWeight,
            double allocatableResource,
            double podResource) {
        if (!(podResource > 0) || !(sumWeight > 0)) {
            return requestReplicas;
        }
        double allocatableReplicas = allocatableResource / podResource;
        double value = requestReplicas + (weight / sumWeight) * allocatableReplicas;
        return (int) Math.floor(value);
    }

    public static int replicas(
            int requestReplicas,
            int limitReplicas,
            double weight,
            double sumWeight,
            double allocatableResource,
            double podResource) {
        return ResourceFormula.clamp(
                raw(requestReplicas, weight, sumWeight, allocatableResource, podResource),
                requestReplicas,
                limitReplicas);
    }
}
