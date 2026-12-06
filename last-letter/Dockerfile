FROM node:22-alpine

WORKDIR /app/last-letter
COPY . .

ENV HOST=0.0.0.0
ENV PORT=8080
EXPOSE 8080

CMD ["node", "server.mjs"]
