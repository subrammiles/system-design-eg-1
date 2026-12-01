FROM node:22-alpine
WORKDIR /app
COPY package*.json ./
RUN npm install --omit=dev && npm cache clean --force
COPY src ./src
COPY scripts ./scripts
# Port 25/587 are privileged: run as root inside the container (or use setcap in production).
CMD ["node", "src/api/server.js"]
