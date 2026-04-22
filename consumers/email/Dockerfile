FROM node:20-alpine

WORKDIR /app

COPY package*.json ./
RUN npm install --omit=dev

COPY shared ./shared
COPY consumers/email ./consumers/email

CMD ["node", "consumers/email/index.js"]