FROM node:22-alpine
WORKDIR /app
COPY package*.json ./
RUN npm install --omit=dev && npm cache clean --force
COPY src ./src
COPY scripts ./scripts
COPY mocks ./mocks
USER node
CMD ["node", "src/booking/server.js"]
