package com.dayo.careround.notificationservice.grpc;

import com.dayo.careround.caretaskservice.grpc.CareTaskQueryServiceGrpc;
import com.dayo.careround.caretaskservice.grpc.TaskWardResponse;
import com.dayo.careround.notificationservice.data.models.enums.EscalationTargetType;
import io.grpc.Status;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

class EscalationTargetClientTest {

    @Test
    void aFailedOrEmptyLookupNeverBlocksTheEscalation() {
        var stub = mock(CareTaskQueryServiceGrpc.CareTaskQueryServiceBlockingStub.class);
        when(stub.withDeadlineAfter(anyLong(), any())).thenReturn(stub);
        EscalationTargetClient client = new EscalationTargetClient();
        ReflectionTestUtils.setField(client, "taskStub", stub);
        UUID ward = UUID.randomUUID();
        when(stub.getTaskWard(any())).thenThrow(Status.UNAVAILABLE.asRuntimeException())
                .thenReturn(TaskWardResponse.getDefaultInstance())
                .thenReturn(TaskWardResponse.newBuilder().setWardId(ward.toString()).build());
        assertThat(client.findWardId(EscalationTargetType.TASK, UUID.randomUUID())).isEmpty();
        assertThat(client.findWardId(EscalationTargetType.TASK, UUID.randomUUID())).isEmpty();
        assertThat(client.findWardId(EscalationTargetType.TASK, UUID.randomUUID())).contains(ward);
    }
}
