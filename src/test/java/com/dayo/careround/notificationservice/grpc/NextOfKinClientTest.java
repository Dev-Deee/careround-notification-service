package com.dayo.careround.notificationservice.grpc;

import com.dayo.careround.patientservice.grpc.NextOfKinResponse;
import com.dayo.careround.patientservice.grpc.PatientCensusServiceGrpc.PatientCensusServiceBlockingStub;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class NextOfKinClientTest {

    private NextOfKinResponse answered(NextOfKinResponse reply) {
        PatientCensusServiceBlockingStub stub = mock(PatientCensusServiceBlockingStub.class);
        when(stub.withDeadlineAfter(anyLong(), any())).thenReturn(stub);
        when(stub.getPrimaryNextOfKin(any())).thenReturn(reply);
        NextOfKinClient client = new NextOfKinClient();
        ReflectionTestUtils.setField(client, "patientStub", stub);
        return client.getPrimaryNextOfKin(UUID.randomUUID()).orElseThrow();
    }

    @Test
    void aContactAnOldPatientServiceDoesNotCallVerifiedIsNotUsed() {
        NextOfKinResponse kin = NextOfKinResponse.newBuilder().setFound(true).setPhone("+2348030000000").build();
        NextOfKinResponse seen = answered(kin);
        assertThat(seen.getFound()).isFalse();
        assertThat(seen.getPhone()).isEmpty();
        assertThat(seen.getReason()).isEqualTo("NONE_VERIFIED");
        assertThat(answered(kin.toBuilder().setVerified(true).build()).getPhone()).isEqualTo("+2348030000000");
    }
}
