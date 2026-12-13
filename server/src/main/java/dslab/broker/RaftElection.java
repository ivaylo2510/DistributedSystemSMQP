package dslab.broker;

import dslab.config.BrokerConfig;

import java.io.PrintWriter;
import java.util.concurrent.atomic.AtomicInteger;

public class RaftElection extends BaseElection {

    private final AtomicInteger votedFor = new AtomicInteger(-1);

    public RaftElection(BrokerConfig config) {
        super(config);
    }

    @Override
    public void initiateElection() {
        if (stopped) return;

        int myId = config.electionId();
        votedFor.set(myId);
        int votes = 1;
        int totalNodes = config.electionPeerIds().length + 1;

        for (int i = 0; i < config.electionPeerIds().length; i++) {
            String response = sendMessageAndReadResponse(
                    config.electionPeerHosts()[i], config.electionPeerPorts()[i], "elect " + myId);

            if (response == null) continue;

            String[] parts = response.trim().split("\\s+");
            if (parts.length == 3 && "vote".equals(parts[0])) {
                try {
                    if (Integer.parseInt(parts[2]) == myId) votes++;
                } catch (NumberFormatException ignored) {
                }
            }
        }

        if (votes > totalNodes / 2) {
            becomeLeader();
        } else {
            votedFor.set(-1);
            resetHeartbeatTimer();
        }
    }

    @Override
    public void handleElect(int candidateId, PrintWriter out) {
        votedFor.compareAndSet(-1, candidateId);
        out.println("vote " + config.electionId() + " " + votedFor.get());
        resetHeartbeatTimer();
    }

    @Override
    public void handleDeclare(int leaderId, PrintWriter out) {
        currentLeaderId.set(leaderId);
        votedFor.set(-1);
        out.println("ack " + config.electionId());
        resetHeartbeatTimer();
    }

    private void becomeLeader() {
        if (stopped) return;

        int myId = config.electionId();
        currentLeaderId.set(myId);

        for (int i = 0; i < config.electionPeerIds().length; i++) {
            sendMessageAndReadResponse(
                    config.electionPeerHosts()[i], config.electionPeerPorts()[i], "declare " + myId);
        }

        startLeaderHeartbeats();
        registerLeaderWithDNS();
    }
}
