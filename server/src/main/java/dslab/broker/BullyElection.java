package dslab.broker;

import dslab.config.BrokerConfig;

import java.io.PrintWriter;

public class BullyElection extends BaseElection {

    public BullyElection(BrokerConfig config) {
        super(config);
    }

    @Override
    public void initiateElection() {
        if (stopped) return;

        int myId = config.electionId();
        boolean higherResponded = false;

        for (int i = 0; i < config.electionPeerIds().length; i++) {
            if (config.electionPeerIds()[i] <= myId) continue;

            String response = sendMessageAndReadResponse(
                    config.electionPeerHosts()[i], config.electionPeerPorts()[i], "elect " + myId);

            if (response != null && "ok".equals(response.trim())) {
                higherResponded = true;
            }
        }

        if (higherResponded) {
            resetHeartbeatTimer();
        } else {
            becomeLeader();
        }
    }

    @Override
    public void handleElect(int candidateId, PrintWriter out) {
        out.println("ok");

        if (candidateId < config.electionId() && !stopped) {
            new Thread(this::initiateElection).start();
        }
    }

    @Override
    public void handleDeclare(int leaderId, PrintWriter out) {
        currentLeaderId.set(leaderId);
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
