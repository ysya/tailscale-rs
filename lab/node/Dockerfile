FROM tailscale/tailscale:v1.106.6
# The lab only reads sshd's first line, over and over: sshd must not take that for an attack.
RUN apk add --no-cache openssh-server && ssh-keygen -A && \
    printf 'PerSourcePenalties no\nMaxStartups 100\n' > /etc/ssh/sshd_config.d/lab.conf
CMD ["/usr/sbin/sshd", "-D"]
