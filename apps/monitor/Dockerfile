# Build stage
FROM oven/bun:1.1.0-alpine AS build

WORKDIR /app

# Copy package files
COPY package.json ./
COPY tsconfig.json ./

# Install dependencies
RUN bun install

# Copy source code
COPY src ./src

# Runtime stage
FROM oven/bun:1.1.0-alpine

WORKDIR /app

# Copy dependencies and source from build stage
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/package.json ./
COPY --from=build /app/tsconfig.json ./
COPY --from=build /app/src ./src

# Run the application
ENTRYPOINT ["bun", "run", "src/index.ts"]
