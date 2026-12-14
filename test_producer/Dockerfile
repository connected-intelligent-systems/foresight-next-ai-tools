FROM node:22-bookworm-slim
WORKDIR /app
COPY test_producer/package.json test_producer/package-lock.json ./
RUN npm ci --omit=dev --ignore-scripts && npm cache clean --force
COPY test_producer/index.js ./
COPY LICENSE NOTICE.md THIRD_PARTY_NOTICES.md /usr/share/doc/foresight-next-ai-tools/
ENV NODE_ENV=production
COPY licenses/ /usr/share/doc/foresight-next-ai-tools/licenses/
USER node
CMD ["node", "index.js"]
